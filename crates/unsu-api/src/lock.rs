//! A lock, or a semaphore, in the KV store (cli.md §6.5). Whoever else uses the same prefix, Consul
//! too, is excluded only by the keys, flags and values below, so they are as recorded.
//!
//! **The clock.** A session lives for its [`TTL`] at least from the moment a server renews it, and
//! that is not before the renewal was sent. So the lock counts as held for [`TTL`] from the sending
//! of the last renewal that succeeded, and no longer, whatever the agent does or does not say. The
//! time is `CLOCK_BOOTTIME`, which goes on while the host sleeps and while the process is stopped.
//! A timer does not, so the clock is read again after each [`TICK`].
//!
//! **A session may end before its clock.** The servers end it as soon as the check of its node fails.
//! Then the lock delay of 15 s keeps the next one out until the clock of the old holder is over; in a
//! semaphore too, as this one looks after it (`Place::is_over`). Consul's does not, so where it shares
//! a semaphore there may be one too many for that time. Nor is there a delay if somebody deletes the
//! keys.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use unsu_structs::DirEntry;

use crate::{Client, Error, KvDelete, KvPut, NewSession, Query};

#[cfg(test)]
mod tests;

/// cli.md §6.5.1 and §6.5.2
const LOCK_FLAGS: u64 = 3_304_740_253_564_472_344;
const SEMAPHORE_FLAGS: u64 = 16_210_313_421_097_356_768;
/// Of the session. cli.md §6.5.1; a server waits for twice as long (server.md §6.2).
const TTL: Duration = Duration::from_secs(15);
/// From one renewal to the next. Consul has 7.5 s (cli.md §6.5.3); this leaves time for a second and
/// a third try before the clock runs out (unsu value, as all below).
const RENEW: Duration = Duration::from_secs(5);
/// The most a renewal takes, and a read of the watch beyond its wait.
const SHORT: Duration = Duration::from_secs(3);
/// The most any other request takes.
const STEP: Duration = Duration::from_secs(10);
/// Between two tries. cli.md §6.5.4
const PAUSE: Duration = Duration::from_secs(1);
/// The longest [`LockOptions::grace`]: one renewal that hangs must still leave time for a second one.
const MAX_GRACE: Duration = Duration::from_secs(7);
/// How long a read waits for the lock to be free. cli.md §6.5.3
const WAIT: Duration = Duration::from_secs(15);
/// How long a read waits for the lock to be lost: a connection that died is found out by then.
const WATCH: Duration = Duration::from_secs(5);
/// How long writes may go unanswered before somebody should know.
const UNANSWERED: Duration = Duration::from_secs(60);
/// How long the time may go on unseen after the host has slept.
const TICK: Duration = Duration::from_millis(250);

/// Which lock to take, and how.
#[derive(Clone, Debug)]
pub struct LockOptions {
    /// Where its keys are. One slash in front and all at the end count for nothing.
    pub prefix: String,
    /// How many may hold it at once: 1 is a lock, more a semaphore. The same for all.
    pub limit: u32,
    /// The name of the session, which everybody who may list sessions reads.
    pub name: Option<String>,
    /// The most to wait for it; for ever if there is none.
    pub timeout: Option<Duration>,
    /// How many reads may fail in a row while it is held, one second apart, before it counts as lost.
    pub monitor_retry: u32,
    /// The time that what works under the lock needs to end. [`Held::lost`] leaves so much of it, if
    /// the lock is not lost at once. 7 s at most.
    pub grace: Duration,
    /// The datacenter; that of the agent if there is none.
    pub datacenter: Option<String>,
    /// Is cancelled when no write has had an answer for a minute. The wait goes on.
    pub unanswered: CancellationToken,
}

/// Why there is no lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockFailure {
    /// The options cannot be used. Nothing was sent.
    Options,
    /// [`LockOptions::timeout`] is over.
    TimedOut,
    /// Somebody wanted it to stop.
    Stopped,
    /// The keys are of another use, or a request failed.
    Failed,
}

/// There is no lock, or it was not given back in order.
#[derive(Debug)]
pub struct LockError {
    /// What happened.
    pub failure: LockFailure,
    /// The reason in words.
    pub why: String,
    /// What may still be there, if the agent did not say that it is gone.
    pub left: Option<String>,
}

impl std::error::Error for LockError {}

impl fmt::Display for LockError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.why)?;
        let Some(left) = &self.left else {
            return Ok(());
        };
        // unsu text; server.md §6.2 and §6.3
        write!(
            f,
            "; {left} may still be there: it ends by itself after 30 s, and what it holds is free 15 s later"
        )
    }
}

impl LockError {
    fn new(failure: LockFailure, why: impl Into<String>) -> Self {
        let (why, left) = (why.into(), None);
        Self { failure, why, left }
    }

    fn failed(why: impl Into<String>) -> Self {
        Self::new(LockFailure::Failed, why)
    }
}

/// What a lock asks of an agent, and the clock.
trait Agent {
    /// It never goes back, and goes on while the host sleeps.
    fn now(&self) -> Duration;
    async fn create(&self, session: &NewSession) -> Result<String, Error>;
    /// `false`: there is no such session.
    async fn renew(&self, id: &str) -> Result<bool, Error>;
    async fn destroy(&self, id: &str) -> Result<(), Error>;
    /// The entry of `key`, or with `recurse` all that begin with it, and the index.
    async fn read(&self, key: &str, recurse: bool, query: Query) -> Read;
    async fn put(&self, key: &str, value: Vec<u8>, how: KvPut) -> Result<bool, Error>;
    async fn delete(&self, key: &str, cas: Option<u64>) -> Result<bool, Error>;
}

type Read = Result<(u64, Vec<DirEntry>), Error>;

struct Remote<'c> {
    client: &'c Client,
    dc: Option<String>,
}

impl Agent for Remote<'_> {
    fn now(&self) -> Duration {
        since_boot()
    }

    async fn create(&self, session: &NewSession) -> Result<String, Error> {
        let created = self.client.session_create(session, self.dc.as_deref());
        created.await
    }

    async fn renew(&self, id: &str) -> Result<bool, Error> {
        let renewed = self.client.session_renew(id, self.dc.as_deref()).await?;
        Ok(renewed.is_some())
    }

    async fn destroy(&self, id: &str) -> Result<(), Error> {
        self.client.session_destroy(id, self.dc.as_deref()).await
    }

    async fn read(&self, key: &str, recurse: bool, mut query: Query) -> Read {
        query.dc.clone_from(&self.dc);
        if recurse {
            let found = self.client.kv_list(key, &query).await?;
            return Ok(found.unwrap_or_default());
        }
        let found = self.client.kv_get(key, &query).await?;
        Ok(found.map(|(at, e)| (at, vec![e])).unwrap_or_default())
    }

    async fn put(&self, key: &str, value: Vec<u8>, mut how: KvPut) -> Result<bool, Error> {
        how.dc.clone_from(&self.dc);
        self.client.kv_put(key, value, how).await
    }

    async fn delete(&self, key: &str, cas: Option<u64>) -> Result<bool, Error> {
        let (recurse, dc) = (false, self.dc.clone());
        let how = KvDelete { recurse, cas, dc };
        self.client.kv_delete(key, how).await
    }
}

/// `request`, but not for longer than `limit`. A write that is cut may still be done.
async fn within<T>(
    limit: Duration,
    request: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    // unsu text
    let late = |_| Err(Error::Lost(format!("no answer within {limit:?}")));
    timeout(limit, request).await.unwrap_or_else(late)
}

/// The clock. Without one nothing counts as held.
fn since_boot() -> Duration {
    unsu_sys::since_boot().unwrap_or(Duration::MAX)
}

/// Until the clock shows `at`.
async fn until(now: impl Fn() -> Duration, at: Duration) {
    loop {
        let left = at.saturating_sub(now());
        if left.is_zero() {
            return;
        }
        sleep(left.min(TICK)).await;
    }
}

/// The value of `.lock` of a semaphore. Written, it has the bytes of cli.md §6.5.2.
#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct Holders {
    limit: i64,
    holders: Option<BTreeMap<String, bool>>,
}

/// Which keys and which session.
struct Place {
    /// Empty, or with a slash at the end.
    below: String,
    limit: u32,
    id: String,
}

impl Place {
    fn new(o: &LockOptions) -> Result<Self, LockError> {
        let options = |why: &str| LockError::new(LockFailure::Options, why);
        if o.limit == 0 {
            // cli.md §6.5
            return Err(options("Lock holder limit must be positive"));
        }
        if o.grace > MAX_GRACE {
            // unsu text
            return Err(options("the time of grace is longer than 7 s"));
        }
        // cli.md §6.5.1, "Prefix"
        let prefix = o.prefix.strip_prefix('/').unwrap_or(&o.prefix);
        let prefix = prefix.trim_end_matches('/');
        if prefix.is_empty() && o.limit > 1 {
            // cli.md §6.5.2
            return Err(options("missing prefix"));
        }
        let mut below = prefix.to_owned();
        if !below.is_empty() {
            below.push('/');
        }
        // One that the server would take for another key (ruling M7-Q18), before anything is sent.
        crate::client::key_path(&below).map_err(|e| options(&e.to_string()))?;
        let (limit, id) = (o.limit, String::new());
        Ok(Self { below, limit, id })
    }

    fn is_semaphore(&self) -> bool {
        self.limit > 1
    }

    fn flags(&self) -> u64 {
        if self.is_semaphore() {
            SEMAPHORE_FLAGS
        } else {
            LOCK_FLAGS
        }
    }

    fn lock(&self) -> String {
        format!("{}.lock", self.below)
    }

    /// The key of a holder of a semaphore, or of one that waits.
    fn own(&self, id: &str) -> String {
        format!("{}{id}", self.below)
    }

    fn put(&self) -> KvPut {
        KvPut {
            flags: self.flags(),
            ..KvPut::default()
        }
    }

    /// Takes `key` for the session.
    async fn claim(&self, agent: &impl Agent, key: &str) -> Result<Option<bool>, LockError> {
        let how = KvPut {
            acquire: Some(self.id.clone()),
            ..self.put()
        };
        told(within(STEP, agent.put(key, Vec::new(), how)).await)
    }

    /// Reads what decides who holds the lock.
    async fn read(&self, agent: &impl Agent, query: Query) -> Read {
        if self.is_semaphore() {
            agent.read(&self.below, true, query).await
        } else {
            agent.read(&self.lock(), false, query).await
        }
    }

    /// `.lock` among `all`.
    ///
    /// # Errors
    /// It is of another use.
    fn find<'a>(&self, all: &'a [DirEntry]) -> Result<Option<&'a DirEntry>, LockError> {
        let key = self.lock();
        let found = all.iter().find(|e| e.key == key);
        if found.is_none_or(|e| e.flags == self.flags()) {
            return Ok(found);
        }
        // cli.md §6.5.1 and §6.5.2
        let what = if self.is_semaphore() {
            "semaphore"
        } else {
            "lock"
        };
        Err(LockError::failed(format!(
            "Existing key does not match {what} use"
        )))
    }

    /// Who holds the semaphore by `.lock`.
    ///
    /// # Errors
    /// It has another limit, or cannot be read.
    fn holders(&self, lock: Option<&DirEntry>) -> Result<BTreeMap<String, bool>, LockError> {
        let value = lock.and_then(|e| e.value.as_ref()).map(|v| v.0.as_slice());
        let Some(value) = value.filter(|v| !v.is_empty()) else {
            return Ok(BTreeMap::new());
        };
        // unsu text behind the colon: that of the reader shows what it found
        let read: Holders = serde_json::from_slice(value)
            .map_err(|_| LockError::failed("lock decoding failed: the value is no semaphore"))?;
        if read.limit != i64::from(self.limit) {
            // cli.md §6.5.2
            return Err(LockError::failed(format!(
                "semaphore limit conflict (lock: {}, local: {})",
                read.limit, self.limit
            )));
        }
        Ok(read.holders.unwrap_or_default())
    }

    /// Whether `id` has a key of its own among `all`, which its session holds.
    fn is_alive(&self, all: &[DirEntry], id: &str) -> bool {
        let key = self.own(id);
        all.iter().any(|e| e.key == key && e.session == id)
    }

    /// Whether the holder `id`, whose key is gone, cannot be at work any more. One that gives its place
    /// back takes itself off `.lock` first, so the session of this one has ended: with the check of
    /// its node, say, long before its clock runs out. As with a lock, the servers give nobody its key
    /// until the lock delay is over (server.md §6.3), so that key tells.
    ///
    /// ruling: Consul drops such a holder at once (cli.md §6.5.2); then there is one too many.
    async fn is_over(
        &self,
        agent: &impl Agent,
        all: &[DirEntry],
        id: &str,
    ) -> Result<bool, LockError> {
        if id.is_empty() || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            // No session has such an ID.
            return Ok(true);
        }
        let key = self.own(id);
        if all.iter().any(|e| e.key == key && e.session.is_empty()) {
            // The end of a session would have taken it away: somebody else has written it.
            return Ok(true);
        }
        if self.claim(agent, &key).await? != Some(true) {
            return Ok(false);
        }
        // If this fails it ends with the session, and nobody takes it for the holder's until then.
        let _ = within(STEP, agent.delete(&key, None)).await;
        Ok(true)
    }

    /// Whether this session holds the lock by `all` (cli.md §6.5.5).
    fn is_held(&self, all: &[DirEntry]) -> bool {
        if !self.is_semaphore() {
            // Whatever somebody has written over it.
            let key = self.lock();
            return all.iter().any(|e| e.key == key && e.session == self.id);
        }
        let Ok(Some(lock)) = self.find(all) else {
            return false;
        };
        let holders = self.holders(Some(lock)).unwrap_or_default();
        holders.contains_key(&self.id) && self.is_alive(all, &self.id)
    }

    /// Writes `.lock` of a semaphore if it still has the index `cas`.
    async fn write(
        &self,
        agent: &impl Agent,
        holders: BTreeMap<String, bool>,
        cas: u64,
    ) -> Result<bool, Error> {
        let (limit, holders) = (i64::from(self.limit), Some(holders));
        let value = serde_json::to_vec(&Holders { limit, holders })
            .map_err(|e| Error::Settings(e.to_string()))?;
        let how = KvPut {
            cas: Some(cas),
            ..self.put()
        };
        agent.put(&self.lock(), value, how).await
    }

    /// Takes the session off the keys; whether nothing is left of them, as somebody else may use
    /// them (cli.md §6.5.3).
    async fn give_back(&self, agent: &impl Agent) -> Result<bool, Error> {
        let (lock, all) = if self.is_semaphore() {
            loop {
                let (_, found) = agent.read(&self.lock(), false, Query::default()).await?;
                let lock = found.first().filter(|e| e.flags == self.flags());
                let mut holders = self.holders(lock).unwrap_or_default();
                let at = lock.map_or(0, |e| e.modify_index);
                if holders.remove(&self.id).is_none() || self.write(agent, holders, at).await? {
                    break;
                }
            }
            agent.delete(&self.own(&self.id), None).await?;
            let (_, all) = self.read(agent, Query::default()).await?;
            (self.lock(), all)
        } else {
            let how = KvPut {
                release: Some(self.id.clone()),
                ..self.put()
            };
            agent.put(&self.lock(), Vec::new(), how).await?;
            let (_, all) = self.read(agent, Query::default()).await?;
            (self.lock(), all)
        };
        let is_used = |e: &DirEntry| e.flags == self.flags() && !e.session.is_empty();
        if all.iter().any(is_used) {
            return Ok(false);
        }
        match all.iter().find(|e| e.key == lock) {
            // A holder whose session has ended may still be at work: see `is_over`.
            // Nor is a value deleted that is not understood.
            Some(e)
                if self.is_semaphore() && !self.holders(Some(e)).is_ok_and(|h| h.is_empty()) =>
            {
                Ok(false)
            }
            Some(e) if e.flags == self.flags() => agent.delete(&lock, Some(e.modify_index)).await,
            Some(_) => Ok(false),
            None => Ok(true),
        }
    }
}

/// What is known of the session.
struct Clock {
    /// When the last renewal that succeeded was sent.
    sent: Duration,
    /// When to send the next one.
    next: Duration,
    /// Why the last one failed.
    failed: Option<String>,
}

impl Clock {
    /// Sends the next renewal when it is due; `true` if the session is gone.
    async fn renew(&mut self, agent: &impl Agent, id: &str) -> bool {
        until(|| agent.now(), self.next).await;
        // Before the request, not after: the server may have counted from then on.
        let sent = agent.now();
        self.next = sent.saturating_add(PAUSE);
        match within(SHORT, agent.renew(id)).await {
            Ok(true) => {
                self.sent = sent;
                self.next = sent.saturating_add(RENEW);
                self.failed = None;
                false
            }
            Ok(false) => true,
            Err(e) => {
                self.failed = Some(e.to_string());
                false
            }
        }
    }

    /// Renews the session until it is gone, or cannot be shown to live on `last` after the sending
    /// of a renewal. Gives the reason.
    async fn keep(&mut self, agent: &impl Agent, id: &str, last: Duration) -> String {
        loop {
            let over = self.sent.saturating_add(last);
            let is_gone = tokio::select! {
                // What comes later than that does not count.
                biased;
                () = until(|| agent.now(), over) => {
                    // unsu text
                    let why = self.failed.take();
                    let why = why.unwrap_or_else(|| "the host slept or the process was stopped".to_owned());
                    return format!("the session was not renewed for {last:?}: {why}");
                }
                is_gone = self.renew(agent, id) => is_gone,
            };
            if is_gone {
                return "the session has ended".to_owned();
            }
        }
    }
}

/// What ends the wait for a lock.
struct Stops {
    token: CancellationToken,
    at: Option<Instant>,
    /// Since when no write has had an answer, and who is told of it.
    since: Option<Instant>,
    unanswered: CancellationToken,
}

impl Stops {
    /// Notes whether a write was `answered`.
    fn note(&mut self, answered: Option<bool>) -> Option<bool> {
        if answered.is_some() {
            self.since = None;
        } else if self.since.get_or_insert_with(Instant::now).elapsed() >= UNANSWERED {
            self.unanswered.cancel();
        }
        answered
    }

    /// `wait`, unless it has to end before. Only for what writes nothing: a write that is cut may be
    /// done all the same.
    async fn or<T>(&self, wait: impl Future<Output = T>) -> Result<T, LockError> {
        let over = async {
            match self.at {
                Some(at) => sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        // cli.md §6.5.4
        let why = "Shutdown triggered or timeout during lock acquisition";
        tokio::select! {
            biased;
            () = self.token.cancelled() => Err(LockError::new(LockFailure::Stopped, why)),
            () = over => Err(LockError::new(LockFailure::TimedOut, why)),
            done = wait => Ok(done),
        }
    }

    /// Reads the keys when they are beyond `index`, or after a time; then `index` is the new one.
    async fn look(
        &self,
        agent: &impl Agent,
        place: &Place,
        index: &mut u64,
    ) -> Result<Vec<DirEntry>, LockError> {
        let left = self
            .at
            .map(|at| at.saturating_duration_since(Instant::now()));
        let wait = left.map_or(WAIT, |left| left.min(WAIT));
        let query = Query {
            wait: Some((*index, wait)),
            ..Query::default()
        };
        let read = within(wait + wait / 16 + STEP, place.read(agent, query));
        let (at, all) = self
            .or(read)
            .await?
            // cli.md §6.5.4
            .map_err(|e| LockError::failed(format!("failed to read lock: {e}")))?;
        *index = next(*index, at);
        Ok(all)
    }
}

/// The index to wait on. A restore takes it back (`http-api.md` §3.4.1).
fn next(before: u64, now: u64) -> u64 {
    if now < before { 0 } else { now }
}

/// Whether it was done, if that is known. If not, the next read shows it.
fn told(put: Result<bool, Error>) -> Result<Option<bool>, LockError> {
    match put {
        Ok(done) => Ok(Some(done)),
        Err(e) if e.may_have_been_done() => Ok(None),
        Err(e) => Err(LockError::failed(e.to_string())),
    }
}

/// Waits until the lock is free and takes it. `wrote` is set before the first write.
async fn take(
    agent: &impl Agent,
    place: &Place,
    stops: &mut Stops,
    wrote: &mut bool,
) -> Result<(), LockError> {
    let (mut index, mut again) = (0, false);
    loop {
        let all = stops.look(agent, place, &mut index).await?;
        if place.is_held(&all) {
            return Ok(());
        }
        let lock = place.find(&all)?;
        if lock.is_some_and(|e| !e.session.is_empty()) {
            again = false;
            if index == 0 {
                stops.or(sleep(PAUSE)).await?;
            }
            continue;
        }
        if again {
            // The delay after a holder that died (server.md §6.3).
            stops.or(sleep(PAUSE)).await?;
        }
        *wrote = true;
        if stops.note(place.claim(agent, &place.lock()).await?) == Some(true) {
            return Ok(());
        }
        (index, again) = (0, true);
    }
}

/// The same for a semaphore.
async fn enter(
    agent: &impl Agent,
    place: &Place,
    stops: &mut Stops,
    wrote: &mut bool,
) -> Result<(), LockError> {
    // ruling: M7-Q31. Before the own key, so that nothing is left of one that has no use here.
    let all = stops.look(agent, place, &mut 0).await?;
    place.holders(place.find(&all)?)?;
    *wrote = true;
    loop {
        match stops.note(place.claim(agent, &place.own(&place.id)).await?) {
            Some(true) => break,
            // unsu text
            Some(false) => return Err(LockError::failed("the server refused the session's key")),
            None => stops.or(sleep(PAUSE)).await?,
        }
    }
    let mut index = 0;
    loop {
        let all = stops.look(agent, place, &mut index).await?;
        if place.is_held(&all) {
            return Ok(());
        }
        if !place.is_alive(&all, &place.id) {
            // Whoever comes next would not count this one.
            return Err(LockError::failed("the session's key is gone"));
        }
        let lock = place.find(&all)?;
        let mut holders = place.holders(lock)?;
        // Itself too: the write below has the answer.
        holders.remove(&place.id);
        let dead = holders.keys().filter(|id| !place.is_alive(&all, id));
        let dead: Vec<_> = dead.cloned().collect();
        for id in &dead {
            if place.is_over(agent, &all, id).await? {
                holders.remove(id);
            }
        }
        if holders.len() as u64 >= u64::from(place.limit) {
            if !dead.is_empty() {
                index = 0;
            }
            if index == 0 {
                stops.or(sleep(PAUSE)).await?;
            }
            continue;
        }
        holders.insert(place.id.clone(), true);
        let at = lock.map_or(0, |e| e.modify_index);
        match stops.note(told(within(STEP, place.write(agent, holders, at)).await)?) {
            Some(true) => return Ok(()),
            Some(false) => {}
            None => stops.or(sleep(PAUSE)).await?,
        }
        index = 0;
    }
}

/// A lock that is held, or was.
struct Hold<A> {
    agent: A,
    place: Place,
    clock: Clock,
    monitor_retry: u32,
    grace: Duration,
    /// What the watch waits on, and how many of its reads have failed in a row.
    index: u64,
    failed: u32,
    /// Whether there may be keys to give back.
    wrote: bool,
}

impl<A: Agent> Hold<A> {
    async fn acquire(
        agent: A,
        o: &LockOptions,
        token: CancellationToken,
    ) -> Result<Self, LockError> {
        let mut place = Place::new(o)?;
        let at = o.timeout.and_then(|t| Instant::now().checked_add(t));
        let mut stops = Stops {
            token,
            at,
            since: None,
            unanswered: o.unanswered.clone(),
        };
        let named = o.name.clone().filter(|n| !n.is_empty());
        let session = NewSession {
            // cli.md §6.5.1 and §6.5.2
            behavior: place.is_semaphore().then(|| "delete".to_owned()),
            // unsu text (ruling M7-Q34)
            name: named.unwrap_or_else(|| format!("unsu lock at '{}'", o.prefix)),
            ttl: "15s".to_owned(),
            ..NewSession::default()
        };
        let sent = agent.now();
        let created = within(STEP, agent.create(&session)).await;
        place.id = created.map_err(|e| LockError {
            // Its ID is not known, so nobody can end it.
            left: e.may_have_been_done().then(|| "a session".to_owned()),
            ..LockError::failed(format!("failed to create session: {e}"))
        })?;
        let mut hold = Self {
            agent,
            place,
            clock: Clock {
                sent,
                next: sent.saturating_add(RENEW),
                failed: None,
            },
            monitor_retry: o.monitor_retry,
            grace: o.grace,
            index: 0,
            failed: 0,
            wrote: false,
        };
        let Err(mut e) = hold.wait(&mut stops).await else {
            return Ok(hold);
        };
        // The first reason counts, and what is left.
        e.left = hold.release().await.err().and_then(|e| e.left);
        Err(e)
    }

    async fn wait(&mut self, stops: &mut Stops) -> Result<(), LockError> {
        let (agent, place, wrote) = (&self.agent, &self.place, &mut self.wrote);
        let taking = async {
            if place.is_semaphore() {
                enter(agent, place, stops, wrote).await
            } else {
                take(agent, place, stops, wrote).await
            }
        };
        tokio::select! {
            biased;
            why = self.clock.keep(agent, &place.id, TTL) => return Err(LockError::failed(why)),
            taken = taking => taken?,
        }
        if stops.token.is_cancelled() {
            // cli.md §6.5.6
            let why = "Shutdown triggered during lock acquisition";
            return Err(LockError::new(LockFailure::Stopped, why));
        }
        // A renewal may have failed meanwhile. Nobody should begin with half the time.
        let fresh = self.clock.sent.saturating_add(RENEW);
        if self.agent.now() > fresh
            && (self.clock.renew(&self.agent, &self.place.id).await
                || self.agent.now() > self.clock.sent.saturating_add(RENEW + SHORT))
        {
            return Err(LockError::failed("the session cannot be renewed"));
        }
        Ok(())
    }

    /// Reads until this session does not hold the lock, or too many reads have failed.
    async fn watch(
        agent: &A,
        place: &Place,
        retry: u32,
        index: &mut u64,
        failed: &mut u32,
    ) -> String {
        loop {
            if *failed > 0 {
                sleep(PAUSE).await;
            }
            let query = Query {
                consistent: true,
                wait: (*index > 0).then_some((*index, WATCH)),
                ..Query::default()
            };
            let limit = if *index > 0 {
                WATCH + WATCH / 16 + SHORT
            } else {
                SHORT
            };
            match within(limit, place.read(agent, query)).await {
                Ok((_, all)) if !place.is_held(&all) => {
                    // unsu text
                    return "its keys do not name this session any more".to_owned();
                }
                Ok((at, _)) => {
                    *failed = 0;
                    *index = next(*index, at);
                    if *index == 0 {
                        sleep(PAUSE).await;
                    }
                }
                Err(e) => {
                    *index = 0;
                    *failed = failed.saturating_add(1);
                    if *failed > retry {
                        return format!("failed to read lock: {e}");
                    }
                }
            }
        }
    }

    /// Why the lock is lost, and until when nobody else can have it.
    async fn lost(&mut self) -> (String, Duration) {
        let id = &self.place.id;
        let watch = Self::watch(
            &self.agent,
            &self.place,
            self.monitor_retry,
            &mut self.index,
            &mut self.failed,
        );
        let why = tokio::select! {
            biased;
            why = self.clock.keep(&self.agent, id, TTL.saturating_sub(self.grace)) => why,
            why = watch => why,
        };
        (why, self.end())
    }

    /// The end of a time of grace that begins now.
    fn end(&self) -> Duration {
        let end = self.clock.sent.saturating_add(TTL);
        end.min(self.agent.now().saturating_add(self.grace))
    }

    /// Gives the keys back and ends the session, which frees the lock in any case.
    async fn release(self) -> Result<bool, LockError> {
        let (agent, place) = (&self.agent, &self.place);
        let given = if self.wrote {
            within(STEP, place.give_back(agent)).await
        } else {
            Ok(true)
        };
        let ended = timeout(STEP, async {
            loop {
                match within(SHORT, agent.destroy(&place.id)).await {
                    // Nobody is there.
                    Err(e @ Error::Connect(_)) => return Err(e),
                    Ok(()) => return Ok(()),
                    Err(_) => sleep(PAUSE).await,
                }
            }
        });
        let ended = ended.await.unwrap_or_else(|_| {
            // unsu text
            Err(Error::Lost("the session could not be ended".to_owned()))
        });
        let left = ended.is_err().then(|| format!("the session {}", place.id));
        match (given, ended) {
            (Ok(is_clean), Ok(())) => Ok(is_clean),
            // cli.md §6.5.5
            (Err(e), _) | (_, Err(e)) => Err(LockError {
                left,
                ..LockError::failed(format!("failed to release lock: {e}"))
            }),
        }
    }
}

/// A lock that this process holds. Nothing renews it but [`Held::lost`], and nothing gives it back
/// but [`Held::release`]: dropped, it stays for some 45 s.
#[must_use]
pub struct Held<'c>(Hold<Remote<'c>>);

/// The lock is lost, or can soon no longer be shown to be held.
#[derive(Debug)]
pub struct Lost {
    /// The reason in words.
    pub why: String,
    end: Duration,
}

impl Lost {
    /// Resolves when the time is over for which nobody else can have the lock: what works under it
    /// must have ended. At once if the host has slept beyond it.
    pub async fn deadline(&self) {
        until(since_boot, self.end).await;
    }
}

/// Waits for the lock and takes it. A write that is under way is waited for, 10 s at most, before
/// `stop` or the timeout counts.
///
/// Dropped before its end it leaves session and keys behind, for some 45 s: use `stop`.
///
/// # Errors
/// The lock is not held, and the session is gone, unless [`LockError::left`] says otherwise. That
/// takes some 20 s at most if the agent does not answer.
pub async fn acquire(
    client: &Client,
    options: LockOptions,
    stop: CancellationToken,
) -> Result<Held<'_>, LockError> {
    unsu_sys::since_boot()
        .map_err(|e| LockError::new(LockFailure::Options, format!("no clock: {e}")))?;
    let dc = options.datacenter.clone();
    let agent = Remote { client, dc };
    Hold::acquire(agent, &options, stop).await.map(Held)
}

impl Held<'_> {
    /// The ID of the session.
    #[must_use]
    pub fn session(&self) -> &str {
        &self.0.place.id
    }

    /// Resolves when the lock is lost, or [`LockOptions::grace`] before the time ends for which it can
    /// be shown to be held. It has to be polled all the time while the lock is held; it may be dropped and called
    /// again.
    pub async fn lost(&mut self) -> Lost {
        let (why, end) = self.0.lost().await;
        Lost { why, end }
    }

    /// The end of the time of grace if the lock is given up now for the reason `why`: nothing needs to
    /// renew it until then.
    #[must_use]
    pub fn give_up(&self, why: &str) -> Lost {
        let (why, end) = (why.to_owned(), self.0.end());
        Lost { why, end }
    }

    /// Gives the lock back. `false`: somebody else uses its keys, so they stay.
    ///
    /// # Errors
    /// The agent refused or did not answer. If the session is gone all the same the lock is free, but
    /// nobody gets it for 15 s (server.md §6.3); [`LockError::left`] says so if it is not.
    pub async fn release(self) -> Result<bool, LockError> {
        self.0.release().await
    }
}
