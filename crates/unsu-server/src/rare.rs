//! Lines of the log that clients can cause.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

/// How often a line that clients can cause is logged (unsu value; ruling M5-Q39).
const LOG_EVERY: Duration = Duration::from_mins(1);

/// A line of the log that is due once a minute.
#[derive(Clone, Default)]
pub struct Rare(Arc<Mutex<(Option<Instant>, u64)>>);

impl Rare {
    /// Whether the line is due, and how many were left out since the last.
    pub fn due(&self) -> Option<u64> {
        let mut rare = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (last, left_out) = &mut *rare;
        if last.is_some_and(|last| last.elapsed() < LOG_EVERY) {
            *left_out += 1;
            return None;
        }
        *last = Some(Instant::now());
        Some(std::mem::take(left_out))
    }
}
