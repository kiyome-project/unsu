//! What the servers told a client agent, kept for a moment: so a flood of queries is no flood at
//! them (ruling: M9-Q16).

use std::collections::HashMap;
use std::hash::Hash;
use std::net::IpAddr;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{Instant, timeout};

use crate::find::NAMES_EVERY;

/// An answer, or the error of asking for it, once it is there. Clones share it.
pub(crate) struct Shared<T>(watch::Receiver<Option<(Instant, Result<T, String>)>>);

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Clone + Send + Sync + 'static> Shared<T> {
    /// Asks in a task of its own, for at most `limit`: whoever waits for it may go.
    pub(crate) fn ask(
        limit: Duration,
        ask: impl Future<Output = Result<T, String>> + Send + 'static,
    ) -> Self {
        let (tx, rx) = watch::channel(None);
        tokio::spawn(async move {
            // unsu text
            let late = |_| Err("the servers did not answer in time".to_owned());
            let answer = timeout(limit, ask).await.unwrap_or_else(late);
            tx.send_replace(Some((Instant::now(), answer)));
        });
        Self(rx)
    }

    pub(crate) async fn get(mut self) -> Result<T, String> {
        let answer = self.0.wait_for(Option::is_some).await;
        let answer = answer.ok().and_then(|a| a.as_ref().map(|(_, a)| a.clone()));
        // unsu text
        answer.unwrap_or_else(|| Err("the lookup ended without an answer".to_owned()))
    }

    /// The answer, if one is there and no error.
    pub(crate) fn good(&self) -> Option<T> {
        self.0.borrow().as_ref()?.1.as_ref().ok().cloned()
    }

    /// Whether it is on its way, or came within [`NAMES_EVERY`].
    pub(crate) fn is_kept(&self) -> bool {
        match &*self.0.borrow() {
            Some((at, _)) => at.elapsed() < NAMES_EVERY,
            None => self.0.has_changed().is_ok(),
        }
    }
}

/// The answers for some keys. A client may ask the servers for half as many within [`NAMES_EVERY`] as this
/// keeps.
pub(crate) struct Answers<K, T> {
    most: usize,
    table: Mutex<Table<K, T>>,
}

struct Table<K, T> {
    by_key: HashMap<K, Shared<T>>,
    /// Since when each client asks, and for how many.
    asked: HashMap<IpAddr, (Instant, usize)>,
}

impl<K: Eq + Hash, T: Clone + Send + Sync + 'static> Answers<K, T> {
    pub(crate) fn new(most: usize) -> Self {
        let table = Table {
            by_key: HashMap::new(),
            asked: HashMap::new(),
        };
        Self {
            most,
            table: Mutex::new(table),
        }
    }

    /// The answer for `key`: the one that is kept, else that of `ask`, as [`Shared::ask`]. With no
    /// room for it, it is for this client alone.
    ///
    /// # Errors
    /// That of `ask`, or `client` has asked for too many.
    pub(crate) async fn get(
        &self,
        key: K,
        client: IpAddr,
        limit: Duration,
        ask: impl Future<Output = Result<T, String>> + Send + 'static,
    ) -> Result<T, String> {
        let answer = self.share(key, client.to_canonical(), limit, ask);
        // unsu text
        answer
            .ok_or("the client asks for too many names that are not there")?
            .get()
            .await
    }

    fn share(
        &self,
        key: K,
        client: IpAddr,
        limit: Duration,
        ask: impl Future<Output = Result<T, String>> + Send + 'static,
    ) -> Option<Shared<T>> {
        let mut table = self.table.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(answer) = table.by_key.get(&key).filter(|a| a.is_kept()) {
            return Some(answer.clone());
        }
        if table.asked.len() >= self.most {
            table
                .asked
                .retain(|_, (since, _)| since.elapsed() < NAMES_EVERY);
        }
        let (since, count) = table.asked.entry(client).or_insert((Instant::now(), 0));
        if since.elapsed() >= NAMES_EVERY {
            (*since, *count) = (Instant::now(), 0);
        }
        if *count >= self.most / 2 {
            return None;
        }
        *count += 1;
        let answer = Shared::ask(limit, ask);
        if table.by_key.len() >= self.most {
            table.by_key.retain(|_, a| a.is_kept());
        }
        if table.by_key.len() < self.most {
            table.by_key.insert(key, answer.clone());
        }
        Some(answer)
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};

    use tokio::time::{advance, sleep};

    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);

    fn client(i: u8) -> IpAddr {
        [10, 0, 0, i].into()
    }

    // req: SEC-007
    #[tokio::test(start_paused = true)]
    async fn who_goes_changes_nothing_for_the_others() {
        // ruling: M9-Q16
        let answers = Answers::new(4);
        let slow = async {
            sleep(NAMES_EVERY * 3).await;
            Ok(1)
        };
        let first = answers.get("a", client(1), LIMIT, slow);
        assert!(timeout(NAMES_EVERY, first).await.is_err());
        let second = answers.get("a", client(2), LIMIT, ready(Ok(2)));
        assert_eq!(second.await, Ok(1));
        advance(NAMES_EVERY).await;
        let third = answers.get("a", client(2), LIMIT, ready(Ok(3)));
        assert_eq!(third.await, Ok(3));

        let never = answers.get("b", client(1), LIMIT, pending());
        let start = Instant::now();
        assert!(never.await.is_err());
        assert_eq!(start.elapsed(), LIMIT);
        // An error is kept too.
        assert!(
            answers
                .get("b", client(2), LIMIT, ready(Ok(4)))
                .await
                .is_err()
        );
        advance(NAMES_EVERY).await;
        assert_eq!(
            answers.get("b", client(2), LIMIT, ready(Ok(4))).await,
            Ok(4)
        );
    }

    // req: SEC-007
    #[tokio::test(start_paused = true)]
    async fn a_client_has_half_of_the_places() {
        // ruling: M9-Q16
        let answers = Answers::new(4);
        let get = |key, i| answers.get(key, client(i), LIMIT, ready(Ok(i)));
        for key in 0..2 {
            assert_eq!(get(key, 1).await, Ok(1));
        }
        assert!(get(2, 1).await.is_err());
        // What is kept takes no place.
        assert_eq!(get(0, 1).await, Ok(1));
        for key in 2..4 {
            assert_eq!(get(key, 2).await, Ok(2));
        }
        // The table is full: these are not kept, and count all the same.
        for i in [3, 4] {
            assert_eq!((get(5, i).await, get(6, i).await), (Ok(i), Ok(i)));
            assert!(get(5, i).await.is_err());
        }
        assert_eq!(answers.table.lock().unwrap().by_key.len(), 4);
        advance(NAMES_EVERY).await;
        assert_eq!(get(5, 1).await, Ok(1));
        assert_eq!(get(5, 3).await, Ok(1));
        assert_eq!(answers.table.lock().unwrap().by_key.len(), 1);
    }
}
