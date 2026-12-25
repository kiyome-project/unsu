//! `retry_join` (`config.md` §5.1, §9.2; ruling M4d-Q26), after ronin's `retry_join`.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use kiyome_core::Clock;
use kiyome_gossip::{Pool, Transport};
use tracing::{info, warn};

use crate::raft::logged;

/// Why a server that ran out of join attempts exits (`config.md` §9.2 `fail-retry-max`).
pub(crate) const EXHAUSTED: &str = "agent: max join LAN retry exhausted, exiting";

/// `Pool::join`, behind a trait for the unit tests.
pub(crate) trait Joiner: Send + Sync {
    /// Joins through `addrs`; the number of nodes contacted, or why none answered.
    fn join(&self, addrs: &[String]) -> impl Future<Output = Result<usize, String>> + Send;
}

impl<T: Transport> Joiner for Pool<T> {
    async fn join(&self, addrs: &[String]) -> Result<usize, String> {
        Pool::join(self, addrs).await.map_err(|e| e.to_string())
    }
}

/// Joins through all of `addrs`, each as written (`[name/]host[:port]`), until one attempt
/// succeeds: at most `max + 1` attempts when `max` is above 0, else without end, `interval`
/// apart on `clock` (ARC-7). Each attempt is counted in `attempts`.
///
/// A join counts as soon as a node answers. A server whose merge check then refuses this node
/// still answered (kiyome-gossip replies before its merge check, Task 8), so such a join is a
/// success here, and the refusal shows only in the members.
///
/// # Errors
/// [`EXHAUSTED`] after the last failed attempt.
pub(crate) async fn retry_join(
    pool: &impl Joiner,
    addrs: &[String],
    interval: Duration,
    max: u32,
    clock: &dyn Clock,
    attempts: &AtomicU64,
) -> Result<usize, String> {
    loop {
        let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
        match pool.join(addrs).await {
            Ok(n) => {
                // unsu text
                info!(nodes = n, "retry_join: joined the LAN pool");
                return Ok(n);
            }
            Err(e) => {
                // unsu text
                warn!(attempt, error = ?logged(&e), "retry_join: attempt failed");
                if max > 0 && attempt > u64::from(max) {
                    return Err(EXHAUSTED.to_owned());
                }
            }
        }
        clock.sleep(interval).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kiyome_testkit::FakeClock;

    use super::*;
    use crate::support::capture;

    struct Refused;

    impl Joiner for Refused {
        fn join(&self, _: &[String]) -> impl Future<Output = Result<usize, String>> + Send {
            std::future::ready(Err("remote error: a\nforged".to_owned()))
        }
    }

    /// Lets the spawned task run until it waits again.
    async fn settle() {
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }

    // req: RFT-004, ARC-7
    #[tokio::test]
    async fn retry_join_waits_on_the_injected_clock() {
        let clock = Arc::new(FakeClock::default());
        let attempts = Arc::new(AtomicU64::new(0));
        let (c, a) = (Arc::clone(&clock), Arc::clone(&attempts));
        let logs = capture::Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());
        let task = tokio::spawn(async move {
            let addrs = ["10.0.0.1".to_owned()];
            retry_join(&Refused, &addrs, Duration::from_secs(30), 3, &*c, &a).await
        });
        settle().await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        clock.advance(Duration::from_secs(29));
        settle().await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        clock.advance(Duration::from_secs(1));
        settle().await;
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        for _ in 0..2 {
            clock.advance(Duration::from_secs(30));
            settle().await;
        }
        // `retry_max` 3: four attempts (config.md §9.2), then the documented text.
        assert_eq!(task.await.unwrap(), Err(EXHAUSTED.to_owned()));
        assert_eq!(attempts.load(Ordering::SeqCst), 4);
        // The text can be the peer's.
        let lines = logs.lines();
        assert!(
            lines.len() == 4 && lines[0].contains(r"a\nforged"),
            "{lines:?}"
        );
    }
}
