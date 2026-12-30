//! What a client agent asks its servers once for all queries (ruling: M9-Q16).
//!
//! The bound at the servers, beside the one read of each lookup: within any second 258 reads for all
//! clients and 34 for one (an IPv6 one with its /64), which are two for each of 128 or 16 questions,
//! of any server and of the leader, and the list of all nodes from both; so 16 MiB or some 2 MiB in
//! replies below [`unsu_server::LARGE`], and of larger ones 8 at a time for UDP and 8 for TCP, those
//! of the lookups included, and the two lists.
//!
//! With a low `max_stale` a stale reply can cost one read more at the leader. Not in the bound: while
//! a server lacks a name that the leader has, each lookup of it reads it there once.
//!
//! A question keeps its place until a second after its answer, so the places are the bound: nothing
//! is counted.

use std::collections::HashMap;
use std::future::poll_fn;
use std::net::IpAddr;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};

use hickory_proto::rr::Name;
use tokio::sync::{Semaphore, watch};
use tokio::time::{Instant, sleep, timeout};
use unsu_server::{Conn, Conns, has_place, place, places, with_places};

use crate::find::{LOOKUP_TIME, NAMES_EVERY};
use crate::lookup::Lookup;

/// The questions of all clients within [`NAMES_EVERY`], and those of one client (unsu
/// values).
const QUESTIONS: u64 = 128;
const OF_CLIENT: u32 = 16;

enum State<T> {
    Asked,
    /// The reply is large.
    Long,
    /// It was large, and there was no place for long work.
    Refused,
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
    /// Asks in a task of its own, so whoever waits for it may go. A large reply takes one of `long`.
    /// `place` goes back [`NAMES_EVERY`] after the answer, whatever that is.
    pub(crate) fn ask(
        long: Option<Arc<Semaphore>>,
        place: Option<Conn>,
        ask: impl Future<Output = Result<T, String>> + Send + 'static,
    ) -> Self {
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
            // unsu text
            let late = |_| Some(Err("the servers did not answer in time".to_owned()));
            let answer = timeout(LOOKUP_TIME, told).await.unwrap_or_else(late);
            let here = |answer| State::Here(Instant::now(), answer);
            tx.send_replace(answer.map_or(State::Refused, here));
            if place.is_some() {
                sleep(NAMES_EVERY).await;
            }
            drop(place);
        });
        Self(rx)
    }

    /// The answer; `None` if there was no place for a large reply. Whoever waits for one takes a place
    /// as well.
    pub(crate) async fn get(mut self) -> Option<Result<T, String>> {
        let is_long = {
            let state = self.0.wait_for(|s| !matches!(s, State::Asked)).await;
            matches!(state.as_deref(), Ok(State::Long))
        };
        if is_long {
            place().await;
        }
        let is_there = |s: &State<T>| matches!(s, State::Refused | State::Here(..));
        let state = self.0.wait_for(is_there).await;
        match state.as_deref() {
            Ok(State::Here(_, answer)) => Some(answer.clone()),
            Ok(_) => None,
            // unsu text
            Err(_) => Some(Err("the lookup ended without an answer".to_owned())),
        }
    }

    /// Whether it is on its way, or came within [`NAMES_EVERY`].
    pub(crate) fn is_kept(&self) -> bool {
        match &*self.0.borrow() {
            State::Here(at, _) => at.elapsed() < NAMES_EVERY,
            State::Refused => false,
            State::Asked | State::Long => self.0.has_changed().is_ok(),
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
    asked: Mutex<HashMap<Question, Answer>>,
}

impl Questions {
    /// The answer to `question`: the one that is kept, else that of `ask`, as [`Shared::ask`] with the
    /// places of this lookup.
    ///
    /// # Errors
    /// That of `ask`, or there is no place.
    pub(crate) async fn get(
        &self,
        question: Question,
        client: IpAddr,
        ask: impl Future<Output = Result<Option<Name>, String>> + Send + 'static,
    ) -> Result<Option<Name>, String> {
        let mut ask = Some(ask);
        loop {
            let answer = self.share(&question, client, &mut ask)?;
            match (answer.get().await, &ask) {
                (Some(answer), _) => return answer,
                // unsu text
                (None, None) => return Err("too many lookups with long work".to_owned()),
                // There was no place for another lookup. This one may have one.
                (None, Some(_)) => {}
            }
        }
    }

    /// The answer that is kept, else that of `ask`, which is gone then.
    fn share(
        &self,
        question: &Question,
        client: IpAddr,
        ask: &mut Option<impl Future<Output = Result<Option<Name>, String>> + Send + 'static>,
    ) -> Result<Answer, String> {
        let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        asked.retain(|_, answer| answer.is_kept());
        if let Some(answer) = asked.get(question) {
            return Ok(answer.clone());
        }
        let place = self.places.take(network(client), OF_CLIENT, QUESTIONS);
        // unsu text
        let place = place.map_err(|_| "too many names that a server does not know")?;
        let ask = ask.take().ok_or("asked twice")?;
        let answer = Shared::ask(places(), Some(place), ask);
        asked.insert(question.clone(), answer.clone());
        Ok(answer)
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
    use std::time::Duration;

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
        a_moment_later().await;
        assert_eq!(get(1, "c").await, Ok(Some(name("c"))));

        let start = Instant::now();
        let never = questions.get(Some(address(2)), ip(1), pending());
        assert!(never.await.is_err());
        assert_eq!(start.elapsed(), LOOKUP_TIME);
        // An error is kept too.
        assert!(get(2, "d").await.is_err());
        a_moment_later().await;
        assert_eq!(get(2, "d").await, Ok(Some(name("d"))));
    }

    /// Until what was answered before is not kept, and its place is free.
    async fn a_moment_later() {
        sleep(NAMES_EVERY + Duration::from_millis(1)).await;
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
        assert_eq!(asked(&q, &mut new, |i| v6(0, i)).await, 16);
        // Many networks have what is left.
        assert_eq!(asked(&q, &mut new, |i| v6(i, 1)).await, 112);
        assert_eq!(q.asked.lock().unwrap().len(), 128);
        // One that is kept is answered.
        let kept = q.get(Some(address(1)), v6(0, 1), pending());
        assert_eq!(kept.await, Ok(None));
        for _ in 0..3 {
            a_moment_later().await;
            assert_eq!(asked(&q, &mut new, |i| v6(i, 1)).await, 128);
        }
        sleep(NAMES_EVERY / 2).await;
        assert_eq!(asked(&q, &mut new, |i| v6(i, 1)).await, 0);
    }

    // req: SEC-007, DNS-003
    #[tokio::test(start_paused = true)]
    async fn a_large_reply_takes_places() {
        // ruling: M6-Q20
        let q = Questions::default();
        let large = async || {
            place().await;
            sleep(Duration::from_secs(2)).await;
            Ok(Some(name("a")))
        };
        let client = |i: u8| IpAddr::from([10, 0, 0, i]);
        let get = |long: &Arc<Semaphore>, i| {
            let answer = q.get(Some(address(1)), client(i), large());
            with_places(Arc::clone(long), answer)
        };
        let (none, two) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(2)));
        // Who has no place is refused, alone and at once.
        let (refused, answered) = tokio::join!(get(&none, 1), get(&two, 2));
        assert!(refused.unwrap().is_err());
        assert_eq!(answered, Some(Ok(Some(name("a")))));
        assert_eq!(two.available_permits(), 2);
        a_moment_later().await;
        // The servers were asked all the same.
        assert!(get(&none, 1).await.unwrap().is_err());
        assert!(q.places.take(client(1), 1, 9).is_err());
        a_moment_later().await;
        assert!(q.places.take(client(1), 1, 9).is_ok());

        let mut first = Box::pin(get(&two, 1));
        assert!(timeout(NAMES_EVERY, &mut first).await.is_err());
        // The task and the first who waits have both places.
        assert_eq!(two.available_permits(), 0);
        assert_eq!(get(&two, 2).await, None);
        assert_eq!(first.await, Some(Ok(Some(name("a")))));
        assert_eq!(two.available_permits(), 2);
        // Who comes later needs none.
        assert_eq!(get(&none, 2).await, Some(Ok(Some(name("a")))));
    }
}
