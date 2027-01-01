//! What a check shows.

/// The status of a check, from the best to the worst.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Status {
    /// `passing`
    Passing,
    /// `warning`
    Warning,
    /// `critical`
    Critical,
}

impl Status {
    /// Its word in the API and the catalog.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Passing => "passing",
            Self::Warning => "warning",
            Self::Critical => "critical",
        }
    }

    /// The status with this word.
    #[must_use]
    pub fn parse(word: &str) -> Option<Self> {
        let all = [Self::Passing, Self::Warning, Self::Critical];
        all.into_iter().find(|s| s.as_str() == word)
    }
}

/// A status, and what came with it. `Debug` is not derived: an output is in no log.
#[derive(Clone, PartialEq, Eq)]
pub struct State {
    /// The status.
    pub status: Status,
    /// The text, the `Output` of the API.
    pub output: String,
}

/// What changed for the catalog: a new output alone can wait (ruling M9-Q8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Update {
    /// Nothing.
    None,
    /// Only the output.
    Output,
    /// The status, and perhaps the output.
    Status,
}

impl State {
    /// What is new in `self` after `old`.
    #[must_use]
    pub fn since(&self, old: &Self) -> Update {
        if self.status != old.status {
            Update::Status
        } else if self.output != old.output {
            Update::Output
        } else {
            Update::None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Status;

    // req: CHK-001
    #[test]
    fn a_status_is_its_word() {
        for s in [Status::Passing, Status::Warning, Status::Critical] {
            assert_eq!(Status::parse(s.as_str()), Some(s));
        }
        for other in ["", "Passing", "maintenance", "critical "] {
            assert_eq!(Status::parse(other), None);
        }
    }
}
