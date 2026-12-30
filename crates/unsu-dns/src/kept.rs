//! What a client agent asks its servers once for all queries (ruling: M9-Q16).
//!
//! The bound at the servers, beside the one read of each lookup: within any second 258 reads for all
//! clients and 130 for one (an IPv6 one with its /64), which are two for each of 128 or 64
//! questions, of any server and of the leader, and the list of all nodes from both; so 16 MiB or
//! 8 MiB in replies below [`unsu_server::LARGE`], and of larger ones 8 at a time for UDP and 8 for
//! TCP, those of the lookups included.
//!
//! With a low `max_stale` a stale reply can cost one read more at the leader. Not in the bound: while
//! a server lacks a name that the leader has, each lookup of it reads it there once.
//!
//! A question keeps its place until its answer is a second old, so the places are the bound: nothing
//! is counted.

use std::collections::HashMap;
use std::future::poll_fn;
use std::net::IpAddr;
use std::pin::pin;
use std::sync::{Mutex, PoisonError};

use hickory_proto::rr::Name;
use tokio::sync::watch;
use tokio::time::{Instant, timeout};
use unsu_server::{Conn, Conns, has_place, place, places, with_places};

use crate::find::{LOOKUP_TIME, NAMES_EVERY};
use crate::lookup::Lookup;

/// The questions of all clients within [`NAMES_EVERY`]; one client has half (unsu value).
const QUESTIONS: u32 = 128;

enum State<T> {
    Asked,
    /// The reply is large.
    Long,
    /// Since when it is there.
    Here(Instant, Result<T, String>),
}

/// An answer that all wait for. Clones share it.
pub(crate) struct Shared<T>(watch::Receiver<State<T>>);

impl<T> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Clone + Send + Sync + 'static> Shared<T> {
    /// Asks in a task of its own, so whoever waits for it may go. A large reply takes one of the
    /// places of this caller, as if it had asked itself.
    pub(crate) fn ask(ask: impl Future<Output = Result<T, String>> + Send + 'static) -> Self {
        let long = places();
        let (tx, rx) = watch::channel(State::Asked);
        tokio::spawn(async move {
            let told = async {
                let mut ask = pin!(ask);
                poll_fn(|cx| {
                    let answer = ask.as_mut().poll(cx);
                    if answer.is_pending() && has_place() {
                        tx.send_if_modified(|state| {
                            let is_new = matches!(state, State::Asked);
                            if is_new {
                                *state = State::Long;
                            }
                            is_new
                        });
                    }
                    answer
                })
                .await
            };
            let told = async {
                match long {
                    Some(long) => with_places(long, told).await,
                    None => Some(told.await),
                }
            };
            // unsu texts
            let answer = match timeout(LOOKUP_TIME, told).await {
                Ok(Some(answer)) => answer,
                Ok(None) => Err("too many lookups with long work".to_owned()),
                Err(_) => Err("the servers did not answer in time".to_owned()),
            };
            tx.send_replace(State::Here(Instant::now(), answer));
        });
        Self(rx)
    }

    /// The answer. Whoever waits for a large reply takes a place as well.
    pub(crate) async fn get(mut self) -> Result<T, String> {
        let is_long = {
            let state = self.0.wait_for(|s| !matches!(s, State::Asked)).await;
            matches!(state.as_deref(), Ok(State::Long))
        };
        if is_long {
            place().await;
        }
        let state = self.0.wait_for(|s| matches!(s, State::Here(..))).await;
        match state.as_deref() {
            Ok(State::Here(_, answer)) => answer.clone(),
            // unsu text
            _ => Err("the lookup ended without an answer".to_owned()),
        }
    }

    /// The answer, if one is there and no error.
    pub(crate) fn good(&self) -> Option<T> {
        match &*self.0.borrow() {
            State::Here(_, answer) => answer.as_ref().ok().cloned(),
            _ => None,
        }
    }

    /// Whether it is on its way, or came within [`NAMES_EVERY`].
    pub(crate) fn is_kept(&self) -> bool {
        match &*self.0.borrow() {
            State::Here(at, _) => at.elapsed() < NAMES_EVERY,
            _ => self.0.has_changed().is_ok(),
        }
    }
}

/// A name that the asked server has not; `None` are the servers.
pub(crate) type Question = Option<Lookup>;

type Answer = Shared<Option<Name>>;

/// The questions that are asked, and what the servers know: for an address its name, for a name
/// itself if the leader has it.
#[derive(Default)]
pub(crate) struct Questions {
    places: Conns,
    asked: Mutex<HashMap<Question, (Answer, Conn)>>,
}

impl Questions {
    /// The answer to `question`: the one that is kept, else that of `ask`, as [`Shared::ask`].
    ///
    /// # Errors
    /// That of `ask`, or there is no place.
    pub(crate) async fn get(
        &self,
        question: Question,
        client: IpAddr,
        ask: impl Future<Output = Result<Option<Name>, String>> + Send + 'static,
    ) -> Result<Option<Name>, String> {
        let answer = {
            let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.retain(|_, (answer, _)| answer.is_kept());
            if let Some((answer, _)) = asked.get(&question) {
                answer.clone()
            } else {
                let place = self
                    .places
                    .take(network(client), QUESTIONS / 2, QUESTIONS.into());
                // unsu text
                let place = place.map_err(|_| "too many names that a server does not know")?;
                let answer = Shared::ask(ask);
                asked.insert(question, (answer.clone(), place));
                answer
            }
        };
        answer.get().await
    }
}

/// `client`, or the /64 of an IPv6 one, which has as many addresses there as it likes.
fn network(client: IpAddr) -> IpAddr {
    match client.to_canonical() {
        IpAddr::V6(ip) => IpAddr::V6((ip.to_bits() & !u128::from(u64::MAX)).into()),
        ip @ IpAddr::V4(_) => ip,
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::sync::Semaphore;
    use tokio::time::{advance, sleep};

    use super::*;

    fn address(i: u32) -> Lookup {
        Lookup::Reverse(IpAddr::from(i.to_be_bytes()))
    }

    fn name(text: &str) -> Name {
        Name::from_ascii(text).unwrap()
    }

    // req: SEC-007
    #[tokio::test(start_paused = true)]
    async fn who_goes_changes_nothing_for_the_others() {
        // ruling: M9-Q16
        let questions = Questions::default();
        let ip = |i: u8| IpAddr::from([10, 0, 0, i]);
        let slow = async {
            sleep(NAMES_EVERY * 3).await;
            Ok(Some(name("a")))
        };
        let first = questions.get(Some(address(1)), ip(1), slow);
        assert!(timeout(NAMES_EVERY, first).await.is_err());
        let get = |i, text| questions.get(Some(address(i)), ip(2), ready(Ok(Some(name(text)))));
        assert_eq!(get(1, "b").await, Ok(Some(name("a"))));
        advance(NAMES_EVERY).await;
        assert_eq!(get(1, "c").await, Ok(Some(name("c"))));

        let start = Instant::now();
        let never = questions.get(Some(address(2)), ip(1), pending());
        assert!(never.await.is_err());
        assert_eq!(start.elapsed(), LOOKUP_TIME);
        // An error is kept too.
        assert!(get(2, "d").await.is_err());
        advance(NAMES_EVERY).await;
        assert_eq!(get(2, "d").await, Ok(Some(name("d"))));
    }

    // req: SEC-007
    #[tokio::test(start_paused = true)]
    async fn the_places_bound_the_questions_of_a_second() {
        // ruling: M9-Q16
        /// How many of 1000 new questions are asked, each by the client that `client` gives.
        async fn asked(q: &Questions, new: &mut u32, client: impl Fn(u32) -> IpAddr) -> usize {
            let mut asked = 0;
            for i in 0..1000 {
                *new += 1;
                let answer = q.get(Some(address(*new)), client(i), ready(Ok(None)));
                asked += usize::from(answer.await.is_ok());
            }
            asked
        }
        let (q, mut new) = (Questions::default(), 0);
        let v6 = |net: u32, host: u32| {
            let bits = (0x2001_0db8_u128 << 96) | (u128::from(net) << 64) | u128::from(host);
            IpAddr::V6(bits.into())
        };
        // One host with many addresses.
        assert_eq!(asked(&q, &mut new, |i| v6(0, i)).await, 64);
        // Many networks have what is left.
        assert_eq!(asked(&q, &mut new, |i| v6(i, 1)).await, 64);
        assert_eq!(q.asked.lock().unwrap().len(), 128);
        // One that is kept is answered.
        let kept = q.get(Some(address(1)), v6(0, 1), pending());
        assert_eq!(kept.await, Ok(None));
        for _ in 0..3 {
            advance(NAMES_EVERY).await;
            assert_eq!(asked(&q, &mut new, |i| v6(i, 1)).await, 128);
        }
        advance(NAMES_EVERY / 2).await;
        assert_eq!(asked(&q, &mut new, |i| v6(i, 1)).await, 0);
    }

    // req: SEC-007, DNS-003
    #[tokio::test(start_paused = true)]
    async fn a_large_reply_takes_places() {
        // ruling: M6-Q20
        let long = Arc::new(Semaphore::new(2));
        let large = async || {
            let ask = async {
                place().await;
                sleep(Duration::from_secs(2)).await;
                Ok(1)
            };
            let shared = with_places(Arc::clone(&long), async { Shared::ask(ask) });
            shared.await.unwrap()
        };
        let wait = |answer: &Shared<i32>| with_places(Arc::clone(&long), answer.clone().get());
        let answer = large().await;
        let mut first = Box::pin(wait(&answer));
        assert!(timeout(NAMES_EVERY, &mut first).await.is_err());
        // The task and the first who waits have both places.
        assert_eq!(long.available_permits(), 0);
        assert_eq!(wait(&answer).await, None);
        let refused = large().await;
        assert!(refused.get().await.is_err());
        assert_eq!(first.await, Some(Ok(1)));
        assert_eq!(long.available_permits(), 2);
        // Who comes later waits for nothing.
        assert_eq!(wait(&answer).await, Some(Ok(1)));
    }
}
