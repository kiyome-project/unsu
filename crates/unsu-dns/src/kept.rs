//! What the servers told a client agent, kept for a moment: so a flood of queries is no flood at
//! them (ruling: M9-Q16).

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

/// An answer or the error of asking for it, kept for a time after it came. Those who want it
/// meanwhile wait for the one that asks.
pub(crate) struct Kept<T>(tokio::sync::Mutex<Option<(Instant, Result<T, String>)>>);

impl<T> Default for Kept<T> {
    fn default() -> Self {
        Self(tokio::sync::Mutex::new(None))
    }
}

impl<T: Clone> Kept<T> {
    /// The answer, from `ask` if there is none from the last `time`.
    pub(crate) async fn get(
        &self,
        time: Duration,
        ask: impl Future<Output = Result<T, String>>,
    ) -> Result<T, String> {
        let mut kept = self.0.lock().await;
        if let Some((_, answer)) = kept.as_ref().filter(|(at, _)| at.elapsed() < time) {
            return answer.clone();
        }
        // It stays if this is dropped while it waits: the servers were asked. unsu text
        *kept = Some((Instant::now(), Err("the lookup before was given up".into())));
        let answer = ask.await;
        *kept = Some((Instant::now(), answer.clone()));
        answer
    }

    fn is_over(&self, time: Duration) -> bool {
        let kept = self.0.try_lock();
        kept.is_ok_and(|kept| kept.as_ref().is_none_or(|(at, _)| at.elapsed() >= time))
    }
}

/// The answers for at most `most` keys at a time.
pub(crate) struct KeptBy<K, T> {
    most: usize,
    time: Duration,
    by_key: Mutex<HashMap<K, Arc<Kept<T>>>>,
}

impl<K: Eq + Hash, T: Clone> KeptBy<K, T> {
    pub(crate) fn new(most: usize, time: Duration) -> Self {
        Self {
            most,
            time,
            by_key: Mutex::default(),
        }
    }

    /// As [`Kept::get`], for `key`; an error if there is no room for it.
    pub(crate) async fn get(
        &self,
        key: K,
        ask: impl Future<Output = Result<T, String>>,
    ) -> Result<T, String> {
        // unsu text
        let kept = self
            .kept(key)
            .ok_or("too many names to ask the servers for")?;
        kept.get(self.time, ask).await
    }

    fn kept(&self, key: K) -> Option<Arc<Kept<T>>> {
        let mut by_key = self.by_key.lock().unwrap_or_else(PoisonError::into_inner);
        if by_key.len() >= self.most && !by_key.contains_key(&key) {
            // Clones are made under the lock only.
            by_key.retain(|_, kept| Arc::strong_count(kept) > 1 || !kept.is_over(self.time));
            if by_key.len() >= self.most {
                return None;
            }
        }
        Some(Arc::clone(by_key.entry(key).or_default()))
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};

    use tokio::time::{advance, timeout};

    use super::*;

    const TIME: Duration = Duration::from_secs(1);

    // req: SEC-007
    #[tokio::test(start_paused = true)]
    async fn who_gives_up_leaves_no_place_to_ask_again() {
        // ruling: M9-Q16
        let kept = KeptBy::new(1, TIME);
        let half = TIME / 2;
        assert!(timeout(half, kept.get(1, pending())).await.is_err());
        assert!(kept.get(1, ready(Ok(1))).await.is_err());
        assert!(kept.get(2, ready(Ok(2))).await.is_err());
        advance(half).await;
        assert_eq!(kept.get(2, ready(Ok(2))).await, Ok(2));
        assert!(kept.get(1, ready(Ok(1))).await.is_err());
        advance(TIME).await;
        // One that is asked for keeps its place, however long that takes.
        let mut long = Box::pin(kept.get(1, pending()));
        assert!(timeout(TIME * 2, &mut long).await.is_err());
        assert!(kept.get(2, ready(Ok(2))).await.is_err());
        drop(long);
        assert_eq!(kept.get(2, ready(Ok(2))).await, Ok(2));
    }
}
