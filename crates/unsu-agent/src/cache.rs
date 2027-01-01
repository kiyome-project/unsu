//! What an agent keeps of its servers' answers, for the HTTP API and DNS (CACHE-001).
//!
//! An answer lies here as it came, under the request that asked for it. One of a list that changes
//! *follows* the servers: a blocking call for it is out all the time (ruling M12-Q1). The others are
//! *kept* until a reader finds them too old. A server has the state itself, so there nothing follows
//! (ruling M12-Q15). The instances of a service are a [`view`].

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{BuildHasher as _, RandomState};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_core::Env;
use kiyome_core::rng::below;
use kiyome_rpc::Body;
use serde::Deserialize;
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, sleep, sleep_until};
use tokio_util::sync::{CancellationToken, DropGuard};
use unsu_config::Config;
use unsu_rpc::{Method, Request, decode_request};
use unsu_server::{Rare, RawReply, Server, least_wait, wait_time};
use unsu_state::fold;

use crate::client::{Failed, Followed};
use crate::look::before;
use crate::servers::News;
use crate::stream::Streams;
use crate::{Client, Upstream};

mod view;
pub use view::{Health, Seen};
use view::{Viewed, Views};

// ruling: M12-Q11, all of these. unsu values.
/// How many answers follow, each with a blocking call, the views on their second way among them, and how
/// many others are kept.
const FOLLOWING: usize = 256;
const KEPT: usize = 1024;
/// The bytes of all answers and their keys, and of one.
pub(crate) const BYTES: usize = 128 << 20;
const ENTRY: usize = 8 << 20;
/// What an entry takes beside its answer and its key.
const OVERHEAD: usize = 1 << 10;
/// An entry ends this long after its last reader.
const UNUSED: Duration = Duration::from_mins(20);
/// One that was read within this time makes no place for others.
const IN_USE: Duration = Duration::from_mins(1);

/// How often what follows is asked for at most while it changes all the time (unsu value).
const EVERY: Duration = Duration::from_secs(1);
/// The wait of a blocking call, and that at a server which knows no leader, in nanoseconds: the age of
/// such an answer is to be known.
const WAIT: i64 = 300_000_000_000;
const LEADERLESS_WAIT: i64 = 10_000_000_000;
/// The first two waits after a sign of a restore: a server can wake its readers before it has the new
/// state (`http-api.md` §3.4.3 run R), and a call with an index above the state's then learns of it only
/// when its time is over. So the answers come 1 and 5 s after the sign.
// ruling: M12-Q19
const SOON: [i64; 2] = [1_000_000_000, 4_000_000_000];
/// How long another server that says less than is known has to catch up, in nanoseconds, before that counts
/// as a restore (unsu value): it may have been cut off until now.
// ruling: M12-Q26
const BEHIND: i64 = 5_000_000_000;
/// The first pause after a second failure, which then doubles, and its upper bounds: a random time
/// between it and twice of it (ruling M12-Q1).
const AGAIN: Duration = Duration::from_millis(200);
const AGAIN_LEAST: Duration = Duration::from_secs(20);
const AGAIN_MOST: Duration = Duration::from_secs(30);
/// How far apart the calls of several entries go out that failed together (unsu value): 256 take a
/// second.
const APART: Duration = Duration::from_millis(4);

/// The requests that a server remembers for `X-Cache` (ruling M12-Q15).
const SEEN: usize = 4096;

/// How a reader asks.
#[derive(Clone, Copy, Default)]
pub struct Ask {
    /// It waits until the answer has a higher index.
    pub index: u64,
    /// For at most so many nanoseconds, as in a request.
    pub wait: i64,
    /// What it takes.
    pub control: Control,
}

/// The `Cache-Control` of a reader (RFC 9111, RFC 5861; rulings M12-Q2, Q3).
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Control {
    /// The oldest answer that goes out before a server is asked; `None` for any. With 0 each reader
    /// asks on its own.
    pub max_age: Option<Duration>,
    /// The oldest one after a server failed; `None` for none.
    pub stale_if_error: Option<Duration>,
}

/// Where an answer is from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Hit {
    /// A server gave it to this reader.
    Miss,
    /// It was there.
    Hit {
        /// For how long it may be wrong.
        age: Duration,
    },
}

/// What a cache has, for tests and load runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Figures {
    /// The answers that follow.
    pub following: usize,
    /// The others.
    pub kept: usize,
    /// The calls that are out.
    pub calls: usize,
    /// The services whose instances are here, and how many of these are fed by calls.
    pub views: usize,
    #[expect(missing_docs, reason = "above")]
    pub fed_by_calls: usize,
    /// The bytes of all.
    pub bytes: usize,
}

/// Whether an answer of this age goes out before a server is asked (ruling M12-Q3).
fn fresh(age: Duration, control: Control) -> bool {
    control.max_age.is_none_or(|max| age <= max)
}

/// Whether one of this age goes out after a server failed (ruling M12-Q2).
fn after_error(age: Duration, control: Control) -> bool {
    control.stale_if_error.is_some_and(|max| age <= max)
}

/// Things in use, which are counted. Clones share it.
#[derive(Clone, Default)]
pub(crate) struct Account(Arc<AtomicUsize>);

/// A part of an [`Account`], until it is dropped.
pub(crate) struct Held(Account, usize);

impl Account {
    /// Takes `n` if there are at most `most` in use then.
    pub(crate) fn take(&self, n: usize, most: usize) -> Option<Held> {
        let (set, get) = (Ordering::AcqRel, Ordering::Acquire);
        let taken = self.0.try_update(set, get, |used| {
            used.checked_add(n).filter(|sum| *sum <= most)
        });
        taken.ok().map(|_| Held(self.clone(), n))
    }

    /// Nothing of it, to [`Held::resize`].
    pub(crate) fn none(&self) -> Held {
        Held(self.clone(), 0)
    }

    pub(crate) fn used(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }
}

impl Held {
    /// Has `n` from now on, less at once and more if there are at most `most` in use then.
    pub(crate) fn resize(&mut self, n: usize, most: usize) -> bool {
        if let Some(more) = n.checked_sub(self.1) {
            let Some(mut more) = self.0.take(more, most) else {
                return false;
            };
            more.1 = 0;
        } else {
            self.0.0.fetch_sub(self.1 - n, Ordering::AcqRel);
        }
        self.1 = n;
        true
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.0.0.fetch_sub(self.1, Ordering::AcqRel);
    }
}

/// A request without what only its reader wants. No `Debug`: a token is in it.
type Key = (Method, Box<[u8]>);

/// What becomes of the answer to a request.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Follows,
    Kept,
    /// It goes past the cache.
    Past,
}

fn kind(request: &Request) -> Kind {
    match request {
        Request::CatalogListServices(_)
        | Request::CatalogServiceNodes(_)
        | Request::CatalogNodeServices(_) => Kind::Follows,
        // ruling: M12-Q6
        Request::HealthServiceNodes(r) if !r.source.node.is_empty() => Kind::Follows,
        Request::CatalogListDatacenters(_) | Request::PreparedQueryExecute(_) => Kind::Kept,
        _ => Kind::Past,
    }
}

/// The key of `request` at an agent of the datacenter `dc` (ruling M12-Q9).
///
/// # Errors
/// It cannot be encoded.
fn key(mut request: Request, dc: &str) -> Result<Key, String> {
    macro_rules! own {
        ($r:ident) => {
            $r.allow_not_modified_response = false;
            $r.allow_stale = true;
            $r.max_age = 0;
            $r.max_query_time = 0;
            $r.max_stale_duration = 0;
            $r.min_query_index = 0;
            $r.must_revalidate = false;
            $r.stale_if_error = 0;
            $r.use_cache = false;
        };
        ($r:ident of $dc:ident) => {
            own!($r);
            if $r.datacenter == $dc {
                $r.datacenter.clear();
            }
        };
    }
    match &mut request {
        Request::CatalogListDatacenters(r) => {
            own!(r);
        }
        Request::CatalogListServices(r) => {
            own!(r of dc);
            r.source.ip.clear();
        }
        Request::CatalogServiceNodes(r) | Request::HealthServiceNodes(r) => {
            own!(r of dc);
            r.source.ip.clear();
            r.service_name = fold(&r.service_name);
        }
        Request::CatalogNodeServices(r) => {
            own!(r of dc);
            r.node = fold(&r.node);
        }
        // A query sorts by the address of the client, and a template can take the case of its name.
        Request::PreparedQueryExecute(r) => {
            own!(r of dc);
        }
        _ => {}
    }
    let body = request.encode().map_err(|e| e.text)?;
    Ok((request.method(), body.into()))
}

/// The request of `key` that waits for an index above `index`, for `wait` nanoseconds.
fn request((method, body): &Key, index: u64, wait: i64) -> Result<Request, String> {
    let request = decode_request(*method, body).map_err(|e| e.text)?;
    Ok(waiting(request, index, wait))
}

fn waiting(mut request: Request, index: u64, wait: i64) -> Request {
    request.set_min_query_index(index);
    request.set_max_query_time(wait);
    request
}

/// What the log calls the answer to `key`: its method and the start of its name, never a filter.
fn name(key: &Key) -> String {
    let name = match decode_request(key.0, &key.1) {
        Ok(Request::CatalogServiceNodes(r) | Request::HealthServiceNodes(r)) => r.service_name,
        Ok(Request::CatalogNodeServices(r)) => r.node,
        Ok(Request::PreparedQueryExecute(r)) => r.query_id_or_name,
        _ => String::new(),
    };
    let end = name.floor_char_boundary(512);
    format!("{} {}", key.0.name(), name.get(..end).unwrap_or_default())
}

/// The query meta of a reply.
#[derive(Deserialize, Default)]
#[serde(default, rename_all = "PascalCase")]
pub(crate) struct Meta {
    index: u64,
    pub(crate) known_leader: bool,
    last_contact: i64,
}

impl Meta {
    /// How long the server had heard from no leader.
    pub(crate) fn contact(&self) -> Duration {
        Duration::from_nanos(u64::try_from(self.last_contact).unwrap_or_default())
    }

    /// Whether the server has no leader and does not say since when.
    pub(crate) fn is_unsure(&self) -> bool {
        !self.known_leader && self.last_contact == 0
    }

    /// From when on the answer that came now may be wrong; `None` if its server has a leader.
    fn since(&self) -> Option<Instant> {
        (!self.known_leader).then(|| before(Instant::now(), self.contact()))
    }
}

/// A reply as it came.
struct Stored {
    reply: RawReply,
    /// Its part of the bytes of all; `None` if there was no room, so that it goes once its readers
    /// have it.
    held: Option<Held>,
}

impl AsRef<[u8]> for Stored {
    fn as_ref(&self) -> &[u8] {
        self.reply.bytes()
    }
}

/// What an entry holds, and how that follows its servers.
trait Content: Clone + Send + Sync + 'static {
    fn entries(places: &mut Places, follows: bool) -> &mut Entries<Self>;

    /// How many entries of the kind there may be.
    fn most(cache: &Inner, follows: bool) -> usize;

    /// The state that `reply` tells.
    fn read(
        entry: &Entry<Self>,
        cache: &Arc<Inner>,
        reply: RawReply,
        asked_at: Instant,
    ) -> impl Future<Output = Result<State<Self>, Failed>> + Send;

    /// Tells the readers, and says whether the entry goes on.
    fn show(entry: &Entry<Self>, state: State<Self>) -> bool;

    /// The state of `entry` stays, and what was read last goes.
    fn keep(_: &Entry<Self>) {}

    /// Ends when there is nothing to follow.
    fn follow(entry: &mut Entry<Self>) -> impl Future<Output = ()> + Send;
}

/// A reply and its method.
#[derive(Clone)]
struct Answer {
    method: Method,
    stored: Arc<Stored>,
}

impl Content for Answer {
    fn entries(places: &mut Places, follows: bool) -> &mut Entries<Self> {
        if follows {
            &mut places.following
        } else {
            &mut places.kept
        }
    }

    fn most(cache: &Inner, follows: bool) -> usize {
        if follows {
            FOLLOWING.saturating_sub(cache.views.by_calls.used())
        } else {
            KEPT
        }
    }

    async fn read(
        entry: &Entry<Self>,
        cache: &Arc<Inner>,
        reply: RawReply,
        asked_at: Instant,
    ) -> Result<State<Self>, Failed> {
        Ok(cache.state(&entry.key, true, reply, asked_at).await?)
    }

    fn show(entry: &Entry<Self>, state: State<Self>) -> bool {
        let is_kept = state.body.stored.held.is_some();
        entry.told.send_modify(|told| told.state = Some(state));
        is_kept
    }

    async fn follow(entry: &mut Entry<Self>) {
        entry.follow_by_calls().await;
    }
}

/// What a server said.
#[derive(Clone)]
struct State<B> {
    body: B,
    index: u64,
    /// When it was asked for.
    asked_at: Instant,
    /// From when on it may be wrong; `None` while it follows.
    since: Option<Instant>,
    /// Its server has no leader and does not say since when.
    is_unsure: bool,
}

impl<B> State<B> {
    fn age(&self) -> Duration {
        self.since.map_or(Duration::ZERO, |at| at.elapsed())
    }
}

impl State<Answer> {
    fn reply(&self) -> RawReply {
        RawReply::kept(self.body.method, self.body.stored.clone())
    }

    fn hit(&self) -> (RawReply, Hit) {
        (self.reply(), Hit::Hit { age: self.age() })
    }
}

/// A call that several readers wait for.
type Asking<B> = watch::Receiver<Option<Result<State<B>, Failed>>>;

/// What the readers of an entry see.
struct Told<B> {
    state: Option<State<B>>,
    /// Why the last call failed.
    error: Option<Failed>,
    /// The call for all readers of a kept answer.
    asking: Option<Asking<B>>,
    /// Nobody goes on with this entry.
    ended: bool,
    /// `state` is newer than what the server says that is asked now.
    is_kept: bool,
}

impl<B> Default for Told<B> {
    fn default() -> Self {
        Self {
            state: None,
            error: None,
            asking: None,
            ended: false,
            is_kept: false,
        }
    }
}

impl<B> Told<B> {
    /// A server refused what is asked for here: its earlier answer is none any more, and this one goes to
    /// all readers (ruling M12-Q18).
    fn refuse(&mut self, error: Failed) {
        self.state = None;
        self.error = Some(error);
        self.ended = true;
    }

    /// The state may be wrong from `at` on.
    fn break_off(&mut self, at: Instant) {
        if let Some(state) = &mut self.state {
            state.since.get_or_insert(at);
        }
    }

    /// The server that the state is from is out of contact since then. Whether that is new.
    fn sees(&mut self, since: Option<Instant>) -> bool {
        let state = self.state.as_mut().filter(|_| !self.is_kept);
        state.is_some_and(|state| std::mem::replace(&mut state.since, since) != since)
    }

    /// Whether `new` is to take the place of the state, which stays if it is newer: one of a server without
    /// a leader can be as old as that server's last contact (ruling M12-Q25).
    fn takes(&mut self, new: &mut State<B>) -> bool {
        self.is_kept = false;
        let old = self.state.as_ref().filter(|old| new.index <= old.index);
        // What still follows is of the same server.
        let times = old.and_then(|old| old.since).zip(new.since);
        let Some((right_until, contact)) = times else {
            return true;
        };
        let is_newer = contact > right_until && !new.is_unsure;
        if Some(new.index) == self.state.as_ref().map(|old| old.index) {
            new.since = Some(if is_newer { contact } else { right_until });
        } else if !is_newer {
            self.is_kept = true;
        }
        !self.is_kept
    }
}

/// An entry of the map.
struct Place<B> {
    id: u64,
    /// Its readers now, and when the last one went if there is none.
    readers: usize,
    unread_since: Instant,
    told: Arc<watch::Sender<Told<B>>>,
    /// For its key, and the rows of a view.
    held: Arc<Mutex<Held>>,
    /// A view of a service without an instance.
    is_empty: bool,
    /// Has the task that follows ask for the present answer.
    look: Arc<Notify>,
    /// Ends that task.
    _end: DropGuard,
}

/// The entries of a kind. Those without a reader are in `unread`, the longest first.
struct Entries<B> {
    all: HashMap<Arc<Key>, Place<B>>,
    unread: BTreeMap<(Instant, u64), Arc<Key>>,
    /// How many of them are empty.
    empty: usize,
}

impl<B> Default for Entries<B> {
    fn default() -> Self {
        Self {
            all: HashMap::new(),
            unread: BTreeMap::new(),
            empty: 0,
        }
    }
}

impl<B> Entries<B> {
    /// Since when the entry that is unread for longest is.
    fn oldest(&self) -> Option<Instant> {
        self.unread.first_key_value().map(|((at, _), _)| *at)
    }

    /// Whether there was one to remove, which nobody has read within [`IN_USE`].
    fn remove_oldest(&mut self) -> bool {
        let oldest = self.unread.first_key_value();
        let oldest = oldest.filter(|((at, _), _)| at.elapsed() >= IN_USE);
        let Some(key) = oldest.map(|(_, key)| Arc::clone(key)) else {
            return false;
        };
        self.evict(&key);
        true
    }

    /// Removes the entry of `key`, which has no reader. Its bytes are free at once, and not only when
    /// its task has ended.
    fn evict(&mut self, key: &Key) {
        if let Some(place) = self.take(key) {
            place.told.send_if_modified(|told| {
                told.state = None;
                false
            });
            lock(&place.held).resize(0, 0);
        }
    }

    /// Removes what nobody has read for [`UNUSED`], and what is empty after [`IN_USE`].
    fn sweep(&mut self) {
        while self.oldest().is_some_and(|at| at.elapsed() >= UNUSED) {
            self.remove_oldest();
        }
        while self.empty > 0 && self.remove_oldest_empty() {}
    }

    /// As [`Self::remove_oldest`], of those that are empty.
    fn remove_oldest_empty(&mut self) -> bool {
        let old = self.unread.iter();
        let mut old = old.take_while(|((at, _), _)| at.elapsed() >= IN_USE);
        let is_empty = |key: &Key| self.all.get(key).is_some_and(|place| place.is_empty);
        let Some(key) = old.find_map(|(_, key)| is_empty(key).then(|| Arc::clone(key))) else {
            return false;
        };
        self.evict(&key);
        true
    }

    fn remove(&mut self, key: &Key, id: u64) {
        if self.all.get(key).is_some_and(|place| place.id == id) {
            self.take(key);
        }
    }

    fn take(&mut self, key: &Key) -> Option<Place<B>> {
        let place = self.all.remove(key)?;
        self.empty -= usize::from(place.is_empty);
        self.unread.remove(&(place.unread_since, place.id));
        Some(place)
    }
}

#[derive(Default)]
struct Places {
    following: Entries<Answer>,
    kept: Entries<Answer>,
    views: Entries<Viewed>,
    /// The ID of the last entry.
    last: u64,
}

impl Places {
    /// Removes the entry that is unread for longest, if that is at least [`IN_USE`], and says whether.
    fn remove_oldest(&mut self) -> bool {
        let (following, kept) = (self.following.oldest(), self.kept.oldest());
        let views = self.views.oldest();
        let oldest = following.into_iter().chain(kept).chain(views).min();
        if oldest.is_none() {
            false
        } else if oldest == following {
            self.following.remove_oldest()
        } else if oldest == kept {
            self.kept.remove_oldest()
        } else {
            self.views.remove_oldest()
        }
    }
}

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The requests that a server had, by their hash.
#[derive(Default)]
struct Recent {
    all: HashMap<u64, Instant>,
    by_time: BTreeSet<(Instant, u64)>,
}

impl Recent {
    /// Whether `hash` was there within [`UNUSED`]; it is now.
    fn again(&mut self, hash: u64) -> bool {
        let now = Instant::now();
        let last = self.all.insert(hash, now);
        if let Some(last) = last {
            self.by_time.remove(&(last, hash));
        }
        self.by_time.insert((now, hash));
        if self.all.len() > SEEN
            && let Some((_, oldest)) = self.by_time.pop_first()
        {
            self.all.remove(&oldest);
        }
        last.is_some_and(|last| now - last < UNUSED)
    }
}

/// What this agent keeps of its servers' answers. Clones share it.
#[derive(Clone)]
pub struct Cache(Arc<Inner>);

struct Inner {
    agent: Upstream,
    config: Arc<Config>,
    env: Env,
    places: Mutex<Places>,
    bytes: Account,
    calls: Account,
    seen: Mutex<Recent>,
    hasher: RandomState,
    full: Rare,
    views: Views,
    /// When the index of an entry last fell: all others then look again.
    fell: watch::Sender<Option<Instant>>,
    stopping: CancellationToken,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.stopping.cancel();
    }
}

/// Who reads an entry, which stays as long. Dropping it is the last time that it was read.
struct Reader<B: Content> {
    cache: Arc<Inner>,
    key: Arc<Key>,
    follows: bool,
    id: u64,
    told: Arc<watch::Sender<Told<B>>>,
}

impl<B: Content> Drop for Reader<B> {
    fn drop(&mut self) {
        let mut places = self.cache.lock();
        let entries = B::entries(&mut places, self.follows);
        if let Some(place) = entries.all.get_mut(&self.key)
            && place.id == self.id
        {
            place.readers -= 1;
            if place.readers == 0 {
                place.unread_since = Instant::now();
                let at = (place.unread_since, self.id);
                entries.unread.insert(at, Arc::clone(&self.key));
            }
        }
    }
}

impl Cache {
    /// The cache of `agent`, which runs with `config`. For a runtime of tokio.
    #[must_use]
    pub fn new(agent: impl Into<Upstream>, config: Arc<Config>, env: Env) -> Self {
        let (agent, bytes) = (agent.into(), Account::default());
        let streams = match &agent {
            Upstream::Client(client) if config.use_streaming_backend => {
                Some(Streams::new(client.clone(), bytes.clone()))
            }
            _ => None,
        };
        let inner = Arc::new(Inner {
            agent,
            config,
            env,
            places: Mutex::default(),
            bytes,
            calls: Account::default(),
            seen: Mutex::default(),
            hasher: RandomState::new(),
            full: Rare::default(),
            views: Views::new(streams),
            fell: watch::Sender::default(),
            stopping: CancellationToken::new(),
        });
        let stop = inner.stopping.clone();
        let sweep = sweep(Arc::downgrade(&inner));
        tokio::spawn(async move { stop.run_until_cancelled(sweep).await });
        Self(inner)
    }

    /// The answer to `request` for `client`, from what is kept if that has it, and where it is from. How
    /// `request` itself waits does not count, and what is kept is asked for with `AllowStale`. A request
    /// of a method that nothing is kept of goes to a server as it is.
    ///
    /// # Errors
    /// The error text of a server.
    pub async fn read(
        &self,
        request: Request,
        ask: Ask,
        client: SocketAddr,
    ) -> Result<(RawReply, Hit), String> {
        let (inner, server) = (&self.0, self.0.agent.server());
        let kind = match (kind(&request), &request) {
            // No view there either (ruling M12-Q15).
            (_, Request::HealthServiceNodes(_)) if server.is_some() => Kind::Follows,
            (kind, _) => kind,
        };
        if kind == Kind::Past {
            let reply = self.past(waiting(request, ask.index, ask.wait), client);
            return Ok((reply.await.map_err(|e| e.text)?, Hit::Miss));
        }
        let key = key(request.clone(), &inner.config.datacenter)?;
        let answer = match (kind, server) {
            (Kind::Follows, Some(server)) => {
                inner.of_server(server, request, &key, ask, client).await
            }
            (Kind::Follows, None) => inner.following(&Arc::new(key), ask, client).await,
            _ => inner.kept(&Arc::new(key), ask, client).await,
        };
        answer.map_err(|e| e.text)
    }

    /// The answer of a server to `request` as it is. A refusal ends what is kept of the same request.
    ///
    /// # Errors
    /// The error text of a server, and whether an earlier answer may still count.
    pub async fn past(&self, request: Request, client: SocketAddr) -> Result<RawReply, Failed> {
        let mut asked = request.clone();
        let answer = self.0.call(request, client).await;
        // Whoever may not read may not read from any server.
        match &mut asked {
            Request::CatalogListDatacenters(r) => r.require_consistent = false,
            Request::CatalogListServices(r) => r.require_consistent = false,
            Request::CatalogServiceNodes(r) | Request::HealthServiceNodes(r) => {
                r.require_consistent = false;
            }
            Request::CatalogNodeServices(r) => r.require_consistent = false,
            Request::PreparedQueryExecute(r) => r.require_consistent = false,
            _ => return answer,
        }
        let Err(e) = &answer else {
            return answer;
        };
        if let Request::HealthServiceNodes(r) = &asked {
            self.0.view_failed(r, e);
        }
        if let Ok(key) = key(asked, &self.0.config.datacenter) {
            self.0.failed(&key, e, client);
        }
        answer
    }

    /// The answer to `request` that follows its servers, if it is there and at most `oldest` old; nobody is
    /// asked.
    #[must_use]
    pub fn followed(&self, request: Request, oldest: Duration) -> Option<RawReply> {
        let key = key(request, &self.0.config.datacenter).ok()?;
        let told = self.0.find::<Answer>(&key)?;
        let told = told.borrow();
        let state = told.state.as_ref().filter(|state| state.age() <= oldest);
        state.map(State::reply)
    }

    /// Has the answer to `request` follow, if it is of a kind that does, for [`Self::followed`]; the
    /// first call for it goes out behind the caller.
    // shortcut: of an answer without room each such call is in vain; have the caller give the reply that
    // it has if that shows up in a load run.
    pub fn follow(&self, request: Request) {
        if kind(&request) == Kind::Follows
            && self.0.agent.server().is_none()
            && let Ok(key) = key(request, &self.0.config.datacenter)
        {
            drop(self.0.enter::<Answer>(&Arc::new(key), true));
        }
    }

    /// Ends all calls that follow, and all waits with the answer there is. What is kept still answers.
    pub fn stop(&self) {
        self.0.stopping.cancel();
    }

    /// What it has.
    #[doc(hidden)]
    #[must_use]
    pub fn figures(&self) -> Figures {
        let places = self.0.lock();
        Figures {
            following: places.following.all.len(),
            kept: places.kept.all.len(),
            calls: self.0.calls.used(),
            views: places.views.all.len(),
            fed_by_calls: self.0.views.by_calls.used(),
            bytes: self.0.bytes.used(),
        }
    }
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, Places> {
        lock(&self.places)
    }

    async fn call(&self, request: Request, client: SocketAddr) -> Result<RawReply, Failed> {
        let _out = self.calls.take(1, usize::MAX);
        self.agent.ask(request, client).await
    }

    /// A read of `key` past what is kept of it failed. If its reader may not read, nobody may with this
    /// token, and it ends. Any other refusal can come from the way of that call alone, as it went by the
    /// leader: what is kept looks again, and that call decides.
    // rulings: M12-Q18 to Q20
    fn failed(self: &Arc<Self>, key: &Key, error: &Failed, client: SocketAddr) {
        if error.lost {
            return;
        }
        if error.denied() {
            for follows in [true, false] {
                let place = Answer::entries(&mut self.lock(), follows).take(key);
                if let Some(place) = place {
                    place.told.send_modify(|told| told.refuse(error.clone()));
                }
            }
            return;
        }
        let places = self.lock();
        if let Some(place) = places.following.all.get(key) {
            place.look.notify_one();
        }
        let kept = places
            .kept
            .all
            .get_key_value(key)
            .map(|(key, _)| Arc::clone(key));
        drop(places);
        // There is one, so it is not entered anew.
        if let Some((reader, _)) = kept.and_then(|key| self.enter::<Answer>(&key, false)) {
            tokio::spawn(async move { reader.ask_together(client).await });
        }
    }

    /// The index of an entry fell, as after a restore: the calls of the others may wait with one that is
    /// above that of the state now. They are told at most once in [`EVERY`].
    // ruling: M12-Q19
    // shortcut: all agents look at the same moments after a restore; spread them at random if that load
    // shows in Phase 5 (ruling M12-Q20).
    fn index_fell(&self) {
        self.fell.send_if_modified(|last| {
            let is_due = last.is_none_or(|last| last.elapsed() >= EVERY);
            if is_due {
                *last = Some(Instant::now());
            }
            is_due
        });
    }

    /// What the entry of `key` that follows says, if there is one. It is read now.
    fn find<B: Content>(&self, key: &Key) -> Option<Arc<watch::Sender<Told<B>>>> {
        let mut places = self.lock();
        let Entries { all, unread, .. } = B::entries(&mut places, true);
        let place = all.get_mut(key)?;
        if place.readers == 0
            && let Some(key) = unread.remove(&(place.unread_since, place.id))
        {
            place.unread_since = Instant::now();
            unread.insert((place.unread_since, place.id), key);
        }
        Some(Arc::clone(&place.told))
    }

    /// The entry of `key` and whether it is new; `None` if there is no place.
    fn enter<B: Content>(
        self: &Arc<Self>,
        key: &Arc<Key>,
        follows: bool,
    ) -> Option<(Reader<B>, bool)> {
        let mut places = self.lock();
        let reader = |key: &Arc<Key>, id, told: &Arc<watch::Sender<Told<B>>>| Reader {
            cache: Arc::clone(self),
            key: Arc::clone(key),
            follows,
            id,
            told: Arc::clone(told),
        };
        let entries = B::entries(&mut places, follows);
        if let Some(place) = entries.all.get_mut(key) {
            if place.readers == 0 {
                entries.unread.remove(&(place.unread_since, place.id));
            }
            place.readers += 1;
            return Some((reader(key, place.id, &place.told), false));
        }
        if self.stopping.is_cancelled() {
            return None;
        }
        if entries.all.len() >= B::most(self, follows) && !entries.remove_oldest() {
            return None;
        }
        let held = self.room(&mut places, key.1.len() + OVERHEAD)?;
        let held = Arc::new(Mutex::new(held));
        places.last += 1;
        let (id, end) = (places.last, CancellationToken::new());
        let told = Arc::new(watch::Sender::new(Told::default()));
        let look = Arc::<Notify>::default();
        let place = Place {
            id,
            readers: 1,
            unread_since: Instant::now(),
            told: Arc::clone(&told),
            held: Arc::clone(&held),
            is_empty: false,
            look: Arc::clone(&look),
            _end: end.clone().drop_guard(),
        };
        B::entries(&mut places, follows)
            .all
            .insert(Arc::clone(key), place);
        drop(places);
        if let (true, Upstream::Client(servers)) = (follows, &self.agent) {
            let (seen, again) = (Arc::clone(&told), Arc::clone(&look));
            let followed = Followed::new(move |since, is_sure| {
                seen.send_if_modified(|told| {
                    if since.is_none() && told.is_kept {
                        // What was set aside is right, and is no longer there.
                        again.notify_one();
                    }
                    if let Some(at) = since.filter(|_| !is_sure) {
                        let is_new = told.state.as_ref().is_some_and(|s| s.since.is_none());
                        told.break_off(at);
                        return is_new;
                    }
                    told.sees(since)
                });
            });
            let entry = Entry {
                cache: Arc::downgrade(self),
                servers: servers.clone(),
                news: servers.news(),
                key: Arc::clone(key),
                id,
                told: Arc::clone(&told),
                held,
                calls: self.calls.clone(),
                followed,
                fell: self.fell.subscribe(),
                look,
                shown_from: String::new(),
                behind: None,
            };
            tokio::spawn(entry.run(self.stopping.clone(), end));
        }
        Some((reader(key, id, &told), true))
    }

    /// `n` of the bytes of all, if there is room.
    fn room(&self, places: &mut Places, n: usize) -> Option<Held> {
        let mut held = self.bytes.none();
        Self::make_room(places, || held.resize(n, BYTES)).then_some(held)
    }

    /// Whether what `takes` wants fits in. If it does not, those that are unread for longest go, but for
    /// those that were read within [`IN_USE`].
    fn make_room(places: &mut Places, mut takes: impl FnMut() -> bool) -> bool {
        loop {
            if takes() {
                return true;
            }
            if !places.remove_oldest() {
                return false;
            }
        }
    }

    /// The answer `reply` to `key`, asked for at `asked_at`; without room for it, it holds none.
    ///
    /// # Errors
    /// A text for a reply that cannot be read.
    async fn state(
        &self,
        key: &Key,
        follows: bool,
        reply: RawReply,
        asked_at: Instant,
    ) -> Result<State<Answer>, String> {
        let method = key.0;
        let meta = if method == Method::CatalogListDatacenters {
            // It has none, and nothing follows it.
            Meta::default()
        } else {
            let permit = reply.permit().await;
            let read = || kiyome_codec::from_slice_with(reply.bytes(), Options::consul());
            // unsu text
            permit
                .run(read)
                .map_err(|_| format!("unsu: cannot read the {} reply", method.name()))?
        };
        let held = if key.1.len() + reply.len() <= ENTRY {
            self.room(&mut self.lock(), reply.len())
        } else {
            None
        };
        let reply = if held.is_some() {
            // Without its part of the budget for calls that are out, and without spare room.
            let mut bytes = reply.into_vec();
            bytes.shrink_to_fit();
            RawReply::new(method, Body::new(bytes))
        } else {
            if let Some(left_out) = self.full.due() {
                // unsu text
                tracing::warn!(
                    answer = name(key),
                    bytes = reply.len(),
                    left_out,
                    "the cache has no room for an answer, so each read of it asks a server"
                );
            }
            reply
        };
        Ok(State {
            body: Answer {
                method,
                stored: Arc::new(Stored { reply, held }),
            },
            index: meta.index,
            asked_at,
            // A blocking call was out for long, and the contact is that of its end.
            since: if follows {
                meta.since()
            } else if meta.known_leader {
                Some(asked_at)
            } else {
                Some(before(asked_at, meta.contact()))
            },
            is_unsure: meta.is_unsure(),
        })
    }

    /// Asks a server for `key` alone, without an entry. A refusal ends the one there is.
    async fn past(
        self: &Arc<Self>,
        key: &Key,
        index: u64,
        wait: i64,
        client: SocketAddr,
    ) -> Result<(RawReply, Hit), Failed> {
        match self.call(request(key, index, wait)?, client).await {
            Ok(reply) => Ok((reply, Hit::Miss)),
            Err(e) => {
                self.failed(key, &e, client);
                Err(e)
            }
        }
    }

    async fn following(
        self: &Arc<Self>,
        key: &Arc<Key>,
        ask: Ask,
        client: SocketAddr,
    ) -> Result<(RawReply, Hit), Failed> {
        let ends = Instant::now() + wait_time(ask.wait, &**self.env.rng());
        let rest = || {
            let rest = ends.saturating_duration_since(Instant::now()).as_nanos();
            // 0 would be the default (rpc.md §9.5).
            i64::try_from(rest).unwrap_or(i64::MAX).max(1)
        };
        let Some((reader, _)) = self.enter::<Answer>(key, true) else {
            return self.past(key, ask.index, ask.wait, client).await;
        };
        let mut told = reader.told.subscribe();
        let is_first = told.borrow_and_update().state.is_none();
        // Whoever goes to a server lets go of the entry first: what that has may count no more, and the
        // wait there can be long.
        let is_there = |t: &Told<Answer>| t.state.is_some() || t.error.is_some() || t.ended;
        // The sender lives as long as `reader`.
        let _ = told.wait_for(is_there).await;
        let first = {
            let told = told.borrow_and_update();
            if let (None, Some(e)) = (&told.state, &told.error) {
                return Err(e.clone());
            }
            told.state.clone()
        };
        let Some(first) = first else {
            drop((told, reader));
            return self.past(key, ask.index, rest(), client).await;
        };
        if !is_first && !fresh(first.age(), ask.control) {
            let entry = Arc::downgrade(&reader.told);
            drop((first, told, reader));
            let answer = self.past(key, ask.index, ask.wait, client).await;
            let Err(e) = answer else {
                return answer;
            };
            let Some(entry) = entry.upgrade().filter(|_| e.lost) else {
                return Err(e);
            };
            let told = entry.borrow();
            let old = told.state.as_ref();
            let old = old.filter(|old| after_error(old.age(), ask.control));
            return old.map(State::hit).ok_or(e);
        }
        if ask.index == 0 || first.index > ask.index {
            return Ok(if is_first {
                (first.reply(), Hit::Miss)
            } else {
                first.hit()
            });
        }
        let (mut had, mut last) = (first.index, first);
        // As the wait of a server: the client's index is passed, or what it saw went away.
        while last.index <= ask.index && last.index >= had {
            if told.borrow().ended && !self.stopping.is_cancelled() {
                drop((last, told, reader));
                return self.past(key, ask.index, rest(), client).await;
            }
            had = last.index;
            tokio::select! {
                biased;
                _ = told.changed() => {}
                () = sleep_until(ends) => break,
                () = self.stopping.cancelled() => break,
            }
            let told = told.borrow_and_update();
            if let (None, Some(e)) = (&told.state, &told.error) {
                return Err(e.clone());
            }
            last = told.state.clone().unwrap_or(last);
        }
        let (reply, hit) = last.hit();
        Ok(if last.age().is_zero() {
            (reply, Hit::Miss)
        } else {
            (reply, hit)
        })
    }

    async fn kept(
        self: &Arc<Self>,
        key: &Arc<Key>,
        ask: Ask,
        client: SocketAddr,
    ) -> Result<(RawReply, Hit), Failed> {
        let Some((reader, _)) = self.enter::<Answer>(key, false) else {
            return self.past(key, 0, 0, client).await;
        };
        let old = |is_good: fn(Duration, Control) -> bool| {
            let told = reader.told.borrow();
            let old = told.state.as_ref();
            old.filter(|old| is_good(old.age(), ask.control))
                .map(State::hit)
        };
        if let Some(old) = old(fresh) {
            return Ok(old);
        }
        let answer = if ask.control.max_age == Some(Duration::ZERO) {
            reader.ask(client).await
        } else {
            reader.ask_together(client).await
        };
        match answer {
            Ok(new) => Ok((new.reply(), Hit::Miss)),
            Err(e) if e.lost => old(after_error).ok_or(e),
            Err(e) => Err(e),
        }
    }

    /// At a server: from its own state, with the headers of a cache (ruling M12-Q15).
    async fn of_server(
        &self,
        server: &Server,
        own: Request,
        key: &Key,
        ask: Ask,
        client: SocketAddr,
    ) -> Result<(RawReply, Hit), Failed> {
        let was_there = {
            let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
            seen.again(self.hasher.hash_one(key))
        };
        // A follower hears from its leader several times a second.
        let age = || {
            server
                .leader_contact()
                .map(|age| Duration::from_secs(age.as_secs()))
        };
        let Some(before) = age() else {
            let reply = self.call(waiting(own, ask.index, ask.wait), client);
            return Ok((reply.await?, Hit::Miss));
        };
        let hit = |reply| {
            let age = age().unwrap_or(before);
            (reply, Hit::Hit { age })
        };
        if fresh(before, ask.control) {
            let reply = self
                .call(request(key, ask.index, ask.wait)?, client)
                .await?;
            return Ok(if was_there {
                hit(reply)
            } else {
                (reply, Hit::Miss)
            });
        }
        match self.call(waiting(own, ask.index, ask.wait), client).await {
            Ok(reply) => Ok((reply, Hit::Miss)),
            Err(e) if e.lost && after_error(age().unwrap_or(before), ask.control) => {
                Ok(hit(self.call(request(key, 0, 0)?, client).await?))
            }
            Err(e) => Err(e),
        }
    }
}

impl Reader<Answer> {
    /// Another one of the same entry, or of nothing if that is gone.
    fn again(&self) -> Self {
        let mut places = self.cache.lock();
        let place = Answer::entries(&mut places, self.follows)
            .all
            .get_mut(&self.key);
        if let Some(place) = place.filter(|place| place.id == self.id) {
            place.readers += 1;
        }
        Self {
            cache: Arc::clone(&self.cache),
            key: Arc::clone(&self.key),
            follows: self.follows,
            id: self.id,
            told: Arc::clone(&self.told),
        }
    }

    fn remove(&self) {
        let mut places = self.cache.lock();
        Answer::entries(&mut places, self.follows).remove(&self.key, self.id);
    }

    /// Asks a server, and keeps its answer unless there is a later one.
    async fn ask(&self, client: SocketAddr) -> Result<State<Answer>, Failed> {
        let (cache, asked_at) = (&self.cache, Instant::now());
        let answer = match request(&self.key, 0, 0) {
            Ok(request) => cache.call(request, client).await,
            Err(e) => Err(e.into()),
        };
        let state = match answer {
            Ok(reply) => {
                let state = cache.state(&self.key, false, reply, asked_at).await;
                state.map_err(Failed::from)
            }
            Err(e) => Err(e),
        };
        match &state {
            Ok(new) if new.body.stored.held.is_some() => {
                self.told.send_if_modified(|told| {
                    let old = told.state.as_ref();
                    // Not once another reader was refused.
                    if !told.ended && old.is_none_or(|old| old.asked_at <= asked_at) {
                        told.state = Some(new.clone());
                    }
                    false
                });
            }
            Ok(_) => self.remove(),
            Err(e) if !e.lost => {
                self.remove();
                self.told.send_modify(|told| told.refuse(e.clone()));
            }
            Err(_) if self.told.borrow().state.is_none() => self.remove(),
            Err(_) => {}
        }
        state
    }

    /// As [`Self::ask`], but all who come before the answer share the call. It goes on if they leave.
    async fn ask_together(&self, client: SocketAddr) -> Result<State<Answer>, Failed> {
        let (tx, rx) = watch::channel(None);
        let mut answer = rx.clone();
        let mut is_first = true;
        self.told.send_if_modified(|told| {
            // Its task ends only with an answer.
            if let Some(asking) = told.asking.as_ref().filter(|a| a.has_changed().is_ok()) {
                (answer, is_first) = (asking.clone(), false);
            } else {
                told.asking = Some(rx);
            }
            false
        });
        if is_first {
            let reader = self.again();
            tokio::spawn(async move {
                let answer = reader.ask(client).await;
                reader.told.send_if_modified(|told| {
                    told.asking = None;
                    false
                });
                tx.send_replace(Some(answer));
            });
        }
        let answer = answer.wait_for(Option::is_some).await;
        // unsu text
        let none = || Err("the read ended without an answer".to_owned().into());
        answer.ok().and_then(|a| a.clone()).unwrap_or_else(none)
    }
}

/// The task of an entry that follows.
struct Entry<B> {
    cache: Weak<Inner>,
    servers: Client,
    news: News,
    key: Arc<Key>,
    id: u64,
    told: Arc<watch::Sender<Told<B>>>,
    held: Arc<Mutex<Held>>,
    calls: Account,
    followed: Followed,
    fell: watch::Receiver<Option<Instant>>,
    look: Arc<Notify>,
    /// The server that the state is from; empty if any other may say less.
    shown_from: String,
    /// Until when one that says less has time.
    behind: Option<Instant>,
}

impl<B: Content> Entry<B> {
    /// Follows until the cache stops, or until the entry is gone, which is `end`.
    async fn run(mut self, stopping: CancellationToken, end: CancellationToken) {
        let is_gone = tokio::select! {
            biased;
            () = stopping.cancelled() => false,
            () = end.cancelled() => true,
            () = B::follow(&mut self) => true,
        };
        if is_gone || self.told.borrow().state.is_none() {
            self.remove();
        }
        self.told.send_modify(|told| {
            told.ended = true;
            told.break_off(Instant::now());
        });
    }

    /// Whether `new` of `server` takes the place of the state, which every answer of a call or a stream has to
    /// ask. Another server that says less never does before it was sure of its leader for [`BEHIND`]; for the
    /// rest see [`Told::takes`]. `None` if the state stays, else whether its index fell, which the other
    /// entries are told.
    fn takes(&mut self, server: &str, new: &mut State<B>) -> Option<bool> {
        let had = self.told.borrow().state.as_ref().map(|state| state.index);
        let is_less = !self.shown_from.is_empty()
            && self.shown_from != server
            && had.is_some_and(|had| new.index < had);
        let now = Instant::now();
        let least = Duration::from_nanos(BEHIND.unsigned_abs());
        // An end that is long over was that of another answer.
        let begun = self.behind.filter(|until| now < *until + least);
        let is_sure = new.since.is_none();
        // It stays older until the looks are sure, and its own time counts.
        new.is_unsure |= is_less && !is_sure;
        let until = (is_less && is_sure).then(|| begun.unwrap_or(now + least));
        self.behind = until.filter(|until| now < *until);
        let mut is_taken = true;
        self.told.send_if_modified(|told| {
            if self.behind.is_some() {
                told.break_off(now);
                (new.since, new.is_unsure) = (Some(now), true);
            }
            is_taken = told.takes(new);
            // Who waits is to know of its age.
            !is_taken
        });
        if !is_taken {
            return None;
        }
        server.clone_into(&mut self.shown_from);
        // 1 is what no longer is there, as a node that left (ruling M4c-Q148).
        let fell = had.is_some_and(|had| new.index < had) && new.index > 1;
        if let Some(cache) = self.cache.upgrade().filter(|_| fell) {
            cache.index_fell();
        }
        Some(fell)
    }

    fn remove(&self) {
        if let Some(cache) = self.cache.upgrade() {
            B::entries(&mut cache.lock(), true).remove(&self.key, self.id);
        }
    }

    /// Follows by blocking calls. Ends when the first one failed, or there is no room.
    async fn follow_by_calls(&mut self) {
        // 0 for the present answer, which is asked for first and whenever the index says nothing: after
        // a failure, as another server counts further or less far, and one that came before the time was
        // over and is no later, as a restore wakes a wait with the old answer (`http-api.md` §3.4.3
        // run R).
        let mut index = 0;
        let mut wait = WAIT;
        let mut soon: std::slice::Iter<'_, i64> = [].iter();
        let mut fell = self.fell.clone();
        // What fell before, while a stream fed the view, says nothing of the first answer.
        fell.mark_unchanged();
        let look = Arc::clone(&self.look);
        let mut failures = 0;
        let mut last = None;
        loop {
            let asked_at = Instant::now();
            let answer = tokio::select! {
                biased;
                // Not from the present answer: one that came from before the restore waits after it.
                Ok(()) = fell.changed(), if index > 0 => {
                    (index, soon) = (0, SOON.iter());
                    // Another server need not catch up.
                    self.shown_from.clear();
                    continue;
                }
                () = look.notified(), if index > 0 => {
                    // Not for each of many readers who fail.
                    sleep_until(asked_at + EVERY).await;
                    index = 0;
                    continue;
                }
                answer = self.ask(index, wait) => answer,
            };
            let state = match answer {
                Ok(reply) => self.state(reply, asked_at).await,
                Err(e) => Err(e),
            };
            match state {
                Ok(None) => return,
                Ok(Some(mut state)) => {
                    if state.since.is_none() {
                        self.followed.leads();
                    }
                    state.since = self.followed.out(state.since);
                    failures = 0;
                    let waited = wait;
                    wait = if state.since.is_none() {
                        WAIT
                    } else {
                        LEADERLESS_WAIT
                    };
                    let (now, before) = (state.index, last.replace(state.index));
                    if self.followed.has_moved {
                        self.told.send_if_modified(|told| {
                            told.break_off(Instant::now());
                            false
                        });
                    }
                    let server = self.followed.from.clone();
                    let taken = self.takes(&server, &mut state);
                    if self.behind.is_some() {
                        wait = BEHIND;
                    }
                    if taken == Some(true) {
                        fell.mark_unchanged();
                    }
                    if taken.is_none() {
                        B::keep(self);
                    } else if !B::show(self, state) {
                        return;
                    }
                    let is_busy = if index == 0 {
                        before.is_some_and(|before| before != now)
                    } else {
                        asked_at.elapsed() < EVERY
                    };
                    let was_woken =
                        index > 0 && now <= index && asked_at.elapsed() < least_wait(waited);
                    index = if is_busy || was_woken { 0 } else { now.max(1) };
                    if was_woken {
                        soon = SOON.iter();
                    }
                    if index > 0 {
                        wait = soon.next().map_or(wait, |soon| wait.min(*soon));
                    }
                    if is_busy {
                        // Not with the index, as a restore within the pause can take that back.
                        sleep_until(asked_at + EVERY).await;
                    }
                }
                Err(e) => {
                    if !e.lost || self.told.borrow().state.is_none() {
                        self.told.send_modify(|told| told.refuse(e));
                        return;
                    }
                    let at = self.followed.lost.take().unwrap_or_else(Instant::now);
                    self.told.send_modify(|told| told.break_off(at));
                    // Without room it is asked for again the same way, as that is what bounds the memory.
                    index = if e.no_room { index } else { 0 };
                    self.pause(failures).await;
                    failures = failures.saturating_add(1);
                }
            }
        }
    }

    async fn ask(&mut self, index: u64, wait: i64) -> Result<RawReply, Failed> {
        let request = request(&self.key, index, wait)?;
        let _out = self.calls.take(1, usize::MAX);
        if self.told.borrow().state.is_none() {
            // Its readers wait, so every server is tried.
            return self.servers.call_first(request, &mut self.followed).await;
        }
        self.servers.call_once(request, &mut self.followed).await
    }

    async fn state(&self, reply: RawReply, asked_at: Instant) -> Result<Option<State<B>>, Failed> {
        let Some(cache) = self.cache.upgrade() else {
            return Ok(None);
        };
        Ok(Some(B::read(self, &cache, reply, asked_at).await?))
    }

    /// Waits before the next try after a failure, which `failures` others came before in a row (ruling
    /// M12-Q1).
    async fn pause(&mut self, failures: u32) {
        let Some((env, entries)) = self.cache.upgrade().map(|cache| {
            let entries = cache.lock().following.all.len();
            (cache.env.clone(), entries)
        }) else {
            return;
        };
        // Those that failed together do not all come at once.
        let apart = APART * u32::try_from(entries.saturating_sub(1)).unwrap_or(u32::MAX);
        if let Some(doubled) = failures.checked_sub(1) {
            let pause = ever_longer(&env, doubled, AGAIN_LEAST, AGAIN_MOST);
            tokio::select! {
                () = sleep(pause) => return,
                () = self.news.next() => {}
            }
        } else {
            self.news.seen();
        }
        sleep(random(&env, apart)).await;
    }
}

/// A random time below `most`.
fn random(env: &Env, most: Duration) -> Duration {
    let most = u64::try_from(most.as_nanos()).unwrap_or(u64::MAX);
    Duration::from_nanos(below(&**env.rng(), most).unwrap_or_default())
}

/// A random pause that begins with [`AGAIN`] to twice of it, is `doubled` so often, and ends with
/// `least` to `most`.
fn ever_longer(env: &Env, doubled: u32, least: Duration, most: Duration) -> Duration {
    let least = AGAIN.saturating_mul(1 << doubled.min(10)).min(least);
    least + random(env, least.min(most.saturating_sub(least)))
}

/// Ends what nobody reads any more.
async fn sweep(cache: Weak<Inner>) {
    loop {
        sleep(IN_USE).await;
        let Some(cache) = cache.upgrade() else {
            return;
        };
        let mut places = cache.lock();
        let Places {
            following,
            kept,
            views,
            ..
        } = &mut *places;
        following.sweep();
        kept.sweep();
        views.sweep();
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use kiyome_core::SystemClock;
    use kiyome_rpc::{Net, Reply, Router, SessionConfig, serve_session};
    use kiyome_testkit::{SeededRng, SeqIdGen};
    use serde::Serialize;
    use tokio::io::{AsyncReadExt as _, DuplexStream, duplex};
    use tokio::task::JoinSet;
    use unsu_config::{Source, Sources, load};
    use unsu_rpc::{NO_LEADER, NO_PATH, NO_SERVERS, STOPPED};
    use unsu_structs::{
        DCSpecificRequest, DatacentersRequest, NodeSpecificRequest, PreparedQueryExecuteRequest,
        QuerySource, ServiceSpecificRequest,
    };

    use super::*;

    const S: Duration = Duration::from_secs(1);

    /// The `Control` of the header `text`, which is well formed.
    fn control(text: &str) -> Control {
        let mut control = Control::default();
        let text = text.to_ascii_lowercase();
        for directive in text.split(',').map(str::trim) {
            let of = |name| {
                let n = directive.strip_prefix(name)?.parse().ok()?;
                Some(Duration::from_secs(n))
            };
            control.max_age = of("max-age=").or(control.max_age);
            control.stale_if_error = of("stale-if-error=").or(control.stale_if_error);
        }
        if text.contains("must-revalidate") {
            control.max_age = Some(Duration::ZERO);
        }
        control
    }

    fn log(name: &str) -> String {
        let dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/server/m12/logs/"
        );
        std::fs::read_to_string(format!("{dir}{name}")).unwrap()
    }

    // req: CACHE-001, API-006
    #[test]
    fn the_recorded_table_of_cache_control() {
        // cache.md §3: each header on an entry of 3 s or more, and what the first read of it got.
        let log = log("d1time-1.txt");
        let (_, log) = log.split_once("=== Cache-Control, each").unwrap();
        let (log, _) = log.split_once(" === ").unwrap();
        let headers = log.lines().filter_map(|l| l.split_once(" --- "));
        let mut rows = 0;
        for (_, header) in headers {
            let sent = if header == "None" {
                String::new()
            } else {
                format!(" [{header}]")
            };
            for route in [
                "catalog/datacenters",
                "query/q/execute",
                "catalog/services",
                "health/service/web",
            ] {
                let read = format!("c1 {route}?cached{sent} -> 200 ");
                // Before each row `max-age=0` is asked for as well, to begin anew.
                let mut lines = log
                    .lines()
                    .skip_while(|l| !l.ends_with(&format!(" --- {header}")));
                let got = lines.find_map(|l| Some(l.split_once(&read)?.1)).unwrap();
                let follows = !matches!(route, "catalog/datacenters" | "query/q/execute");
                let age = if follows { Duration::ZERO } else { S * 3 };
                let is_fresh = fresh(age, control(header));
                assert_eq!(is_fresh, got.starts_with("HIT"), "{route} {header}: {got}");
                rows += 1;
            }
        }
        assert_eq!(rows, 4 * 18);
    }

    // req: CACHE-001, API-006
    #[test]
    fn the_recorded_table_without_a_server() {
        // cache.md §5.1: a kept answer of 12 and of 40 s.
        let log = log("d1stale-1.txt");
        let (mut age, mut hidden, mut rescued) = (None, 0, 0);
        for line in log.lines() {
            if let Some((_, of)) = line.split_once("=== ") {
                let of = of.strip_suffix(" s after the read, a query of its own");
                age = of.map(|n| Duration::from_secs(n.parse().unwrap()));
            }
            let (Some(age), Some((got, headers))) = (age, line.rsplit_once(": ")) else {
                continue;
            };
            for header in headers.split(" | ") {
                let control = control(header);
                let (first, last) = (fresh(age, control), after_error(age, control));
                let what = format!("{header} at {age:?}");
                if got.contains("200 HIT") {
                    assert!(first, "{what}");
                    continue;
                }
                assert!(!first, "{what}");
                // ruling: M12-Q2: `stale-if-error` counts, and nothing else hides the error.
                let asked = control.stale_if_error.is_some_and(|n| n >= age);
                assert_eq!(last, asked, "{what}");
                if last {
                    rescued += 1;
                } else if got.contains("200 MISS") {
                    hidden += 1;
                }
            }
        }
        // At each age 20 of 40 rows had the old answer as a MISS and 10 a 500.
        assert_eq!((hidden, rescued), (12 + 16, 12 + 6));
    }

    /// The request with every field set, and whether each field changes the key.
    macro_rules! fields {
        ($variant:ident, $request:ident, {$($field:ident: $value:expr => $changes:expr),* $(,)?}) => {{
            // Without `..`: a new field needs a line here.
            let one = $request { $($field: $value),* };
            let key = |r: &$request| key(Request::$variant(Box::new(r.clone())), "dc1").unwrap();
            let none = key(&$request::default());
            $({
                let mut r = $request::default();
                r.$field = one.$field.clone();
                assert_ne!(r, $request::default(), stringify!($field));
                let field = concat!(stringify!($request), ".", stringify!($field));
                assert_eq!(key(&r) != none, $changes, "{field}");
            })*
            // What the key keeps goes to the server as it was.
            assert_eq!(key(&one), {
                let Request::$variant(sent) = request(&key(&one), 0, 0).unwrap() else {
                    panic!("another method");
                };
                key(&sent)
            });
        }};
    }

    fn source() -> QuerySource {
        QuerySource {
            ip: "192.0.2.1".into(),
            ..QuerySource::default()
        }
    }

    // req: CACHE-001
    #[test]
    #[expect(clippy::too_many_lines, reason = "a line for each field")]
    fn the_key_has_all_that_changes_an_answer() {
        // ruling: M12-Q9
        let meta = || Some([("a".to_owned(), "b".to_owned())].into_iter().collect());
        fields!(CatalogListDatacenters, DatacentersRequest, {
            allow_not_modified_response: true => false,
            allow_stale: true => false,
            filter: "f".into() => true,
            max_age: 1 => false,
            max_query_time: 1 => false,
            max_stale_duration: 1 => false,
            min_query_index: 1 => false,
            must_revalidate: true => false,
            require_consistent: true => true,
            stale_if_error: 1 => false,
            token: "t".into() => true,
            use_cache: true => false,
        });
        fields!(CatalogListServices, DCSpecificRequest, {
            allow_not_modified_response: true => false,
            allow_stale: true => false,
            datacenter: "dc2".into() => true,
            filter: "f".into() => true,
            max_age: 1 => false,
            max_query_time: 1 => false,
            max_stale_duration: 1 => false,
            min_query_index: 1 => false,
            must_revalidate: true => false,
            node_meta_filters: meta() => true,
            peer_name: "p".into() => true,
            require_consistent: true => true,
            source: source() => false,
            stale_if_error: 1 => false,
            token: "t".into() => true,
            use_cache: true => false,
        });
        for variant in [Request::CatalogServiceNodes, Request::HealthServiceNodes] {
            let of = |name: &str| {
                let request = ServiceSpecificRequest {
                    service_name: name.into(),
                    datacenter: "dc1".into(),
                    ..ServiceSpecificRequest::default()
                };
                key(variant(Box::new(request)), "dc1").unwrap()
            };
            assert!(of("Web") == of("wEB") && of("web") != of("webs"));
            let no_dc = ServiceSpecificRequest {
                service_name: "web".into(),
                ..ServiceSpecificRequest::default()
            };
            assert_eq!(key(variant(Box::new(no_dc)), "dc1").unwrap(), of("web"));
        }
        fields!(CatalogServiceNodes, ServiceSpecificRequest, {
            api_gateway: true => true,
            allow_not_modified_response: true => false,
            allow_stale: true => false,
            connect: true => true,
            datacenter: "dc2".into() => true,
            filter: "f".into() => true,
            health_filter_type: 1 => true,
            ingress: true => true,
            max_age: 1 => false,
            max_query_time: 1 => false,
            max_stale_duration: 1 => false,
            merge_central_config: true => true,
            min_query_index: 1 => false,
            must_revalidate: true => false,
            node_meta_filters: meta() => true,
            peer_name: "p".into() => true,
            port_name: "p".into() => true,
            require_consistent: true => true,
            sameness_group: "g".into() => true,
            service_address: "a".into() => true,
            service_kind: serde_json::from_str("\"k\"").unwrap() => true,
            service_name: "s".into() => true,
            service_tag: "t".into() => true,
            service_tags: Some(vec!["t".into()]) => true,
            source: source() => false,
            stale_if_error: 1 => false,
            tag_filter: true => true,
            token: "t".into() => true,
            use_cache: true => false,
        });
        fields!(CatalogNodeServices, NodeSpecificRequest, {
            allow_not_modified_response: true => false,
            allow_stale: true => false,
            datacenter: "dc2".into() => true,
            filter: "f".into() => true,
            max_age: 1 => false,
            max_query_time: 1 => false,
            max_stale_duration: 1 => false,
            merge_central_config: true => true,
            min_query_index: 1 => false,
            must_revalidate: true => false,
            node: "n".into() => true,
            peer_name: "p".into() => true,
            require_consistent: true => true,
            stale_if_error: 1 => false,
            token: "t".into() => true,
            use_cache: true => false,
        });
        fields!(PreparedQueryExecute, PreparedQueryExecuteRequest, {
            agent: source() => true,
            allow_not_modified_response: true => false,
            allow_stale: true => false,
            connect: true => true,
            datacenter: "dc2".into() => true,
            filter: "f".into() => true,
            limit: 1 => true,
            max_age: 1 => false,
            max_query_time: 1 => false,
            max_stale_duration: 1 => false,
            min_query_index: 1 => false,
            must_revalidate: true => false,
            query_id_or_name: "q".into() => true,
            require_consistent: true => true,
            // `Near: _ip` sorts by it.
            source: source() => true,
            stale_if_error: 1 => false,
            token: "t".into() => true,
            use_cache: true => false,
        });
        let of = |name| key(query(name, ""), "dc1").unwrap();
        assert_ne!(of("Q"), of("q"));
        // ruling: M12-Q6
        let near = ServiceSpecificRequest {
            source: QuerySource {
                node: "n1".into(),
                ..source()
            },
            ..ServiceSpecificRequest::default()
        };
        let far = ServiceSpecificRequest::default();
        for (request, follows) in [(near.clone(), true), (far.clone(), false)] {
            let request = Request::HealthServiceNodes(Box::new(request));
            assert_eq!(kind(&request) == Kind::Follows, follows);
        }
        let of = |r| key(Request::CatalogServiceNodes(Box::new(r)), "dc1").unwrap();
        assert_ne!(of(near), of(far));
    }

    // req: CACHE-001, SEC-004
    #[test]
    fn the_log_names_a_service_and_no_filter() {
        let request = ServiceSpecificRequest {
            service_name: "ä".repeat(600),
            filter: "secret".into(),
            token: "secret".into(),
            ..ServiceSpecificRequest::default()
        };
        let key = key(Request::CatalogServiceNodes(Box::new(request)), "dc1").unwrap();
        assert_eq!(
            name(&key),
            format!("Catalog.ServiceNodes {}", "ä".repeat(256))
        );
    }

    fn services(token: &str, filter: &str) -> Request {
        Request::CatalogListServices(Box::new(DCSpecificRequest {
            token: token.into(),
            filter: filter.into(),
            ..DCSpecificRequest::default()
        }))
    }

    fn service(name: &str) -> Request {
        Request::CatalogServiceNodes(Box::new(ServiceSpecificRequest {
            service_name: name.into(),
            ..ServiceSpecificRequest::default()
        }))
    }

    fn query(name: &str, token: &str) -> Request {
        Request::PreparedQueryExecute(Box::new(PreparedQueryExecuteRequest {
            query_id_or_name: name.into(),
            token: token.into(),
            ..PreparedQueryExecuteRequest::default()
        }))
    }

    /// What the servers say to every request.
    #[derive(Clone, Default, Serialize, Deserialize)]
    #[serde(default, rename_all = "PascalCase")]
    struct Said {
        index: u64,
        known_leader: bool,
        last_contact: i64,
        value: u64,
        token: String,
        pad: String,
    }

    #[derive(Deserialize, Default, Clone)]
    #[serde(default, rename_all = "PascalCase")]
    struct Asked {
        min_query_index: u64,
        max_query_time: i64,
        allow_stale: bool,
        allow_not_modified_response: bool,
        token: String,
    }

    #[derive(Default)]
    struct World {
        said: Said,
        /// The values it had, and since when.
        values: Vec<(Instant, u64)>,
        /// Goes up when all who wait get the answer there was, as after a restore.
        woken: u64,
        error: Option<String>,
        /// The next replies have no index.
        nameless: u32,
        /// When and where each request came, but for a flood.
        asked: Vec<(Instant, String, Asked)>,
        /// How many came with index 0, and how many wait now.
        plain: usize,
        waiting: usize,
        /// The node that is asked for is not there.
        node_gone: bool,
        /// The servers that are down, and those that say nothing any more.
        down: Vec<String>,
        silent: Vec<String>,
        /// Since when a server has no leader; those without one say what they had then.
        lost: BTreeMap<String, (Instant, Said)>,
        /// Those of them that had none since their start, and do not know since when.
        restarted: Vec<String>,
        /// How often each was looked at.
        looks: BTreeMap<String, usize>,
        /// Those where nobody may read a key without a token (rpc.md §9.23).
        denies: Vec<String>,
        /// A blocking call is answered with the contact that the server had when it came.
        is_consul: bool,
        /// How long an answer takes.
        slow: Duration,
        is_flood: bool,
    }

    /// The servers `a` and `b`, which have the same state.
    #[derive(Clone, Default)]
    struct Servers {
        world: Arc<Mutex<World>>,
        changed: Arc<watch::Sender<()>>,
    }

    #[derive(Clone)]
    struct At(String, Servers);

    impl Servers {
        fn with<T>(&self, change: impl FnOnce(&mut World) -> T) -> T {
            change(&mut self.world.lock().unwrap())
        }

        /// As [`Self::with`], and all who wait look again.
        fn tell(&self, change: impl FnOnce(&mut World)) {
            self.with(change);
            self.changed.send_replace(());
        }

        fn set(&self, index: u64) {
            self.tell(|w| {
                w.said.index = index;
                w.said.value += 1;
                w.values.push((Instant::now(), w.said.value));
            });
        }

        fn change(&self) {
            let index = self.with(|w| w.said.index);
            self.set(index + 1);
        }

        /// All who wait get the answer there was, and the index is `index` (http-api.md §3.4.3).
        fn restore(&self, index: u64) {
            self.tell(|w| w.woken += 1);
            self.set(index);
        }

        fn plain(&self) -> usize {
            self.with(|w| w.plain)
        }

        fn waiting(&self) -> usize {
            self.with(|w| w.waiting)
        }

        fn fail(&self, error: Option<&str>) {
            self.with(|w| w.error = error.map(str::to_owned));
        }

        /// `server` has had no leader for `ago`, and has the value it had then.
        fn lose(&self, server: &str, ago: Duration, index: u64, value: u64) {
            let said = Said {
                index,
                value,
                ..Said::default()
            };
            let at = Instant::now() - ago;
            self.tell(|w| drop(w.lost.insert(server.to_owned(), (at, said))));
        }

        /// What `server` says now.
        fn says(&self, server: &str) -> Said {
            self.with(|w| match w.lost.get(server) {
                Some((_, said)) if w.restarted.iter().any(|s| s == server) => said.clone(),
                Some((at, said)) => Said {
                    last_contact: i64::try_from(at.elapsed().as_nanos()).unwrap(),
                    ..said.clone()
                },
                None => w.said.clone(),
            })
        }

        /// Only `up` answer; the others lose their connections.
        fn up(&self, up: &[&str]) {
            let down = ["a", "b"].into_iter().filter(|s| !up.contains(s));
            self.tell(|w| w.down = down.map(str::to_owned).collect());
        }

        fn cache(&self, seed: u64) -> Cache {
            let mut sources = Sources::default();
            let hcl = "data_dir = \"/unused\"\nbind_addr = \"10.0.0.1\"";
            sources.sources.push(Source::Hcl(hcl.into()));
            let cfg = Arc::new(load(&sources).unwrap().config);
            let addrs = vec!["a".to_owned(), "b".to_owned()];
            let client = Client::of(self.clone(), Arc::clone(&cfg), addrs);
            let env = Env::new(
                Arc::new(SystemClock::new()),
                Arc::new(SeededRng::new(seed)),
                Arc::new(SeqIdGen::default()),
            );
            Cache::new(client, cfg, env)
        }
    }

    struct Waits(Servers);

    impl Drop for Waits {
        fn drop(&mut self) {
            self.0.world.lock().unwrap().waiting -= 1;
        }
    }

    impl Router for At {
        async fn call(&self, method: String, body: Vec<u8>, _: SocketAddr) -> Reply {
            let (servers, mut changed) = (&self.1, self.1.changed.subscribe());
            if method == "KVS.Get" {
                servers.with(|w| *w.looks.entry(self.0.clone()).or_default() += 1);
            }
            let is_silent = || servers.with(|w| w.silent.contains(&self.0));
            if is_silent() {
                std::future::pending::<()>().await;
            }
            if method == "Status.Leader" {
                let leads = servers.with(|w| !w.lost.contains_key(&self.0));
                return Ok(kiyome_codec::to_vec(if leads { "a:8300" } else { "" }).unwrap());
            }
            if method == "KVS.Get" && servers.with(|w| w.denies.contains(&self.0)) {
                return Err("Permission denied: anonymous token lacks permission".into());
            }
            if method == "KVS.Get" {
                return Ok(kiyome_codec::to_vec(&servers.says(&self.0)).unwrap());
            }
            let asked: Asked = kiyome_codec::from_slice(&body).unwrap();
            let slow = servers.with(|w| {
                w.plain += usize::from(asked.min_query_index == 0);
                if !w.is_flood {
                    let at = Instant::now();
                    w.asked.push((at, self.0.clone(), asked.clone()));
                }
                w.slow
            });
            if !slow.is_zero() {
                sleep(slow).await;
            }
            let of_node = method == "Catalog.NodeServices";
            let (mut said, woken) = (servers.says(&self.0), servers.with(|w| w.woken));
            let came = said.clone();
            if asked.min_query_index > 0 {
                servers.with(|w| w.waiting += 1);
                let _waits = Waits(servers.clone());
                let ends = Instant::now() + unsu_server::least_wait(asked.max_query_time);
                let is_over = |w: &World, said: &Said| {
                    let (index, most) = (said.index, asked.min_query_index);
                    // It wakes whoever saw it.
                    if of_node && w.node_gone {
                        most > 1
                    } else {
                        index > most
                    }
                };
                while !servers.with(|w| is_over(w, &said)) {
                    tokio::select! {
                        _ = changed.changed() => {}
                        () = sleep_until(ends) => {
                            said = servers.says(&self.0);
                            break;
                        }
                    }
                    if servers.with(|w| w.woken) != woken {
                        break;
                    }
                    said = servers.says(&self.0);
                }
                if servers.with(|w| w.is_consul) {
                    (said.known_leader, said.last_contact) = (came.known_leader, came.last_contact);
                }
            }
            if is_silent() {
                std::future::pending::<()>().await;
            }
            let error = servers.with(|w| {
                if w.nameless > 0 {
                    w.nameless -= 1;
                    said.index = 0;
                }
                if of_node && w.node_gone {
                    said.index = 1;
                }
                w.error.clone()
            });
            if let Some(e) = error {
                return Err(e.into());
            }
            said.token = asked.token;
            if method == "Catalog.ListDatacenters" {
                let names = vec![said.value.to_string()];
                return Ok(kiyome_codec::to_vec(&names).unwrap());
            }
            Ok(kiyome_codec::to_vec(&said).unwrap())
        }
    }

    impl Net for Servers {
        type Stream = DuplexStream;
        type Listener = ();

        async fn accept(&self, (): &()) -> io::Result<(DuplexStream, SocketAddr)> {
            std::future::pending().await
        }

        async fn connect(&self, addr: &str) -> io::Result<DuplexStream> {
            tokio::task::yield_now().await;
            if self.world.lock().unwrap().down.iter().any(|s| s == addr) {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            let (near, mut far) = duplex(64 << 10);
            let at = At(addr.to_owned(), self.clone());
            let (world, mut changed) = (Arc::clone(&self.world), self.changed.subscribe());
            let addr = addr.to_owned();
            tokio::spawn(async move {
                let peer = SocketAddr::from(([10, 0, 0, 1], 1));
                let session = async {
                    // rpc.md §1
                    assert_eq!(far.read_u8().await.unwrap(), 0x04);
                    let config = SessionConfig::default();
                    let _ = serve_session(Box::new(far), peer, at, config).await;
                };
                let cut = async {
                    while !world.lock().unwrap().down.contains(&addr) {
                        let _ = changed.changed().await;
                    }
                };
                tokio::select! {
                    () = session => {}
                    () = cut => {}
                }
            });
            Ok(near)
        }
    }

    const ME: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 9);

    fn index(index: u64, wait: Duration) -> Ask {
        Ask {
            index,
            wait: i64::try_from(wait.as_nanos()).unwrap(),
            ..Ask::default()
        }
    }

    fn with(text: &str) -> Ask {
        Ask {
            control: control(text),
            ..Ask::default()
        }
    }

    /// The value and the token of an answer, and where it is from.
    fn said((reply, hit): (RawReply, Hit)) -> (u64, String, Hit) {
        if let Ok(said) = kiyome_codec::from_slice::<Said>(reply.bytes()) {
            return (said.value, said.token, hit);
        }
        let names: Vec<String> = kiyome_codec::from_slice(reply.bytes()).unwrap();
        (names[0].parse().unwrap(), String::new(), hit)
    }

    async fn get(cache: &Cache, request: Request, ask: Ask) -> Result<(u64, Hit), String> {
        let (value, _, hit) = said(cache.read(request, ask, ME).await?);
        Ok((value, hit))
    }

    const NOW: Hit = Hit::Hit {
        age: Duration::ZERO,
    };

    fn aged(age: Duration) -> Hit {
        Hit::Hit { age }
    }

    /// Servers at index 10 with the value 1, and a cache.
    fn start(seed: u64) -> (Servers, Cache) {
        let servers = Servers::default();
        servers.with(|w| w.said.known_leader = true);
        servers.set(10);
        let cache = servers.cache(seed);
        (servers, cache)
    }

    fn datacenters() -> Request {
        Request::CatalogListDatacenters(Box::default())
    }

    // req: CACHE-001 (ruling M12-Q1)
    #[test]
    fn what_is_kept_follows() {
        fn some(seeds: impl Iterator<Item = u64>) {
            for seed in seeds {
                let mut runtime = tokio::runtime::Builder::new_current_thread();
                let runtime = runtime.enable_all().start_paused(true).build();
                runtime.unwrap().block_on(follow_a_script(seed));
            }
        }
        std::thread::scope(|scope| {
            for thread in 0..4 {
                scope.spawn(move || some((0..1000).skip(thread).step_by(4)));
            }
        });
    }

    async fn follow_a_script(seed: u64) {
        let (servers, cache) = start(seed);
        let rng = SeededRng::new(seed);
        let mut readers = JoinSet::new();
        let requests = || {
            [
                services("", ""),
                services("t", ""),
                service("web"),
                datacenters(),
            ]
        };
        for _ in 0..40 {
            sleep(Duration::from_millis(below(&rng, 4000).unwrap())).await;
            let now = servers.with(|w| w.said.index);
            match below(&rng, 12).unwrap() {
                0..=2 => servers.change(),
                3 => (0..5).for_each(|_| servers.change()),
                4 => servers.tell(|w| w.woken += 1),
                5 => servers.restore(1 + below(&rng, now).unwrap()),
                6 => {
                    servers.with(|w| w.nameless = 2);
                    servers.change();
                }
                7 => servers.fail(Some(NO_LEADER)),
                8 => servers.up(&["b"]),
                9 => servers.up(&["a"]),
                10 => servers.up(&[]),
                _ => {
                    servers.fail(None);
                    servers.up(&["a", "b"]);
                }
            }
            for request in requests() {
                let of = match below(&rng, 6).unwrap() {
                    0 => index(now, S * 3),
                    1 => index(now.saturating_sub(1), S * 2),
                    2 => index(now + 5, S),
                    3 => with("max-age=0"),
                    _ => Ask::default(),
                };
                let (cache, servers) = (cache.clone(), servers.clone());
                readers.spawn(async move {
                    let Ok((value, hit)) = get(&cache, request, of).await else {
                        return;
                    };
                    let age = match hit {
                        Hit::Miss => Duration::ZERO,
                        Hit::Hit { age } => age,
                    };
                    // It was so no earlier than `age` ago, or a second more while all changes.
                    let since = Instant::now().checked_sub(age + S * 11 / 10);
                    let values = servers.with(|w| w.values.clone());
                    let next = values.iter().find(|(_, v)| *v == value + 1);
                    let is_right = next.is_none_or(|(until, _)| Some(*until) >= since);
                    assert!(is_right, "seed {seed}: {value}, {hit:?}");
                });
            }
        }
        servers.fail(None);
        servers.up(&["a", "b"]);
        servers.with(|w| w.nameless = 0);
        servers.change();
        while let Some(done) = readers.join_next().await {
            done.unwrap();
        }
        // The longest pause, what the calls that failed together are apart, and then another server that says
        // less after a restore.
        sleep(AGAIN_MOST + S * 8).await;
        let last = servers.with(|w| w.said.value);
        let figures = cache.figures();
        assert_eq!(servers.waiting(), figures.following, "seed {seed}");
        assert_eq!(figures.calls, figures.following, "seed {seed}");
        let [a, b, c, _] = requests();
        for request in [a, b, c] {
            let (value, _) = get(&cache, request, Ask::default()).await.unwrap();
            assert_eq!(value, last, "seed {seed}");
        }
        // None was asked again but those that were not there.
        assert_eq!(cache.figures().following, 3, "seed {seed}");
        assert!(
            servers.with(|w| w
                .asked
                .iter()
                .all(|(_, _, asked)| !asked.allow_not_modified_response && asked.allow_stale)),
            "seed {seed}"
        );
    }

    // req: CACHE-001 (ruling M12-Q1)
    #[tokio::test(start_paused = true)]
    async fn not_modified_is_never_asked_for() {
        let (servers, cache) = start(1);
        for request in [
            Request::CatalogListServices(Box::new(DCSpecificRequest {
                allow_not_modified_response: true,
                ..DCSpecificRequest::default()
            })),
            Request::CatalogServiceNodes(Box::new(ServiceSpecificRequest {
                allow_not_modified_response: true,
                ..ServiceSpecificRequest::default()
            })),
        ] {
            get(&cache, request, Ask::default()).await.unwrap();
        }
        sleep(S).await;
        servers.change();
        sleep(S).await;
        servers.with(|w| {
            assert_eq!(w.asked.len(), 6);
            assert!(w.asked.iter().all(|a| !a.2.allow_not_modified_response));
        });
    }

    // req: CACHE-001 (rulings M12-Q1, Q2)
    #[tokio::test(start_paused = true)]
    async fn age_counts_from_the_break() {
        let (servers, cache) = start(1);
        let read = |ask| get(&cache, service("web"), ask);
        assert_eq!(read(Ask::default()).await, Ok((1, Hit::Miss)));
        sleep(S * 100).await;
        assert_eq!(read(Ask::default()).await, Ok((1, NOW)));
        servers.up(&[]);
        sleep(S * 9).await;
        assert_eq!(read(Ask::default()).await, Ok((1, aged(S * 9))));
        assert_eq!(read(with("max-age=9")).await, Ok((1, aged(S * 9))));
        // A server is asked, for as long as a call may take.
        assert!(read(with("max-age=8")).await.is_err());
        let Ok((1, Hit::Hit { age })) = read(with("max-age=0, stale-if-error=60")).await else {
            panic!("no old answer");
        };
        assert!(age > S * 9 && age < S * 60, "{age:?}");
        assert!(read(with("max-age=0, stale-if-error=9")).await.is_err());
        servers.up(&["a", "b"]);
        sleep(AGAIN_MOST).await;
        assert_eq!(read(with("max-age=0")).await, Ok((1, NOW)));
    }

    // req: CACHE-001 (ruling M12-Q1)
    #[tokio::test(start_paused = true)]
    async fn without_a_leader_age_adds_the_contact() {
        let (servers, cache) = start(1);
        let contact = |known, secs: i64| {
            servers.with(|w| {
                w.said.known_leader = known;
                w.said.last_contact = secs * 1_000_000_000;
            });
        };
        contact(false, 30);
        for request in [service("web"), query("q", "")] {
            get(&cache, request.clone(), Ask::default()).await.unwrap();
            sleep(S * 3).await;
            let old = get(&cache, request, Ask::default()).await;
            assert_eq!(old, Ok((1, aged(S * 33))));
        }
        // It is asked for again without a change, as a leader changes nothing.
        contact(true, 7);
        sleep(S * 12).await;
        let read = get(&cache, service("web"), Ask::default());
        assert_eq!(read.await, Ok((1, NOW)));
    }

    /// Reads for `time` and gives `look` the time since the start, the value and the age.
    async fn read_for(cache: &Cache, time: Duration, look: impl Fn(Duration, u64, Duration)) {
        let start = Instant::now();
        while start.elapsed() < time {
            let (value, hit) = get(cache, service("web"), Ask::default()).await.unwrap();
            let age = match hit {
                Hit::Hit { age } => age,
                Hit::Miss => Duration::ZERO,
            };
            look(start.elapsed(), value, age);
            sleep(S).await;
        }
    }

    /// What it takes until an agent knows that its server is silent or has no leader.
    const KNOWN: Duration = Duration::from_secs(41);

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_silent_server_is_noticed() {
        for one_answers in [false, true] {
            let (servers, cache) = start(1);
            get(&cache, service("web"), Ask::default()).await.unwrap();
            sleep(S * 100).await;
            servers.tell(|w| {
                w.silent.push("a".into());
                if !one_answers {
                    w.silent.push("b".into());
                }
            });
            servers.change();
            read_for(&cache, S * 400, |since, value, age| {
                if since > KNOWN {
                    // The other server is not sure before its second look.
                    let is_right = value == 2 && (age.is_zero() || since < KNOWN + S * 6);
                    let is_told = value == 1 && age + S >= since;
                    assert!(
                        is_right && one_answers || is_told,
                        "{since:?}: {value} {age:?}"
                    );
                }
                // The second look in a row, and then another server.
                assert!(!one_answers || value == 2 || since < S * 60, "{since:?}");
            })
            .await;
            servers.tell(|w| w.silent.clear());
            sleep(KNOWN).await;
            let now = get(&cache, service("web"), Ask::default()).await;
            assert_eq!(now, Ok((2, NOW)));
        }
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_server_that_lost_its_leader_is_noticed() {
        for (is_consul, one_leads) in [(false, false), (true, false), (false, true), (true, true)] {
            let (servers, cache) = start(1);
            servers.with(|w| w.is_consul = is_consul);
            get(&cache, service("web"), Ask::default()).await.unwrap();
            sleep(S * 100).await;
            servers.lose("a", Duration::ZERO, 10, 1);
            if !one_leads {
                servers.lose("b", Duration::ZERO, 10, 1);
            }
            servers.change();
            read_for(&cache, S * 700, |since, value, age| {
                if since > KNOWN {
                    let is_right = value == 2 && age.is_zero();
                    let is_told = value == 1 && age + S >= since && age <= since + S * 30;
                    assert!(
                        is_right && one_leads || is_told,
                        "{is_consul} {since:?}: {value} {age:?}"
                    );
                }
                assert!(!one_leads || value == 2 || since < S * 60, "{since:?}");
            })
            .await;
            servers.tell(|w| w.lost.clear());
            sleep(KNOWN).await;
            let now = get(&cache, service("web"), Ask::default()).await;
            assert_eq!(now, Ok((2, NOW)), "{is_consul} {one_leads}");
        }
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_new_server_that_is_silent_makes_no_age_lower() {
        let (servers, cache) = start(1);
        let Upstream::Client(client) = &cache.0.agent else {
            panic!("no client");
        };
        let lost = Instant::now();
        servers.lose("a", Duration::ZERO, 10, 1);
        servers.tell(|w| w.silent.push("b".into()));
        let a = client.look("a");
        sleep(S * 70).await;
        assert_eq!(a.out(), Some(lost));
        let b = client.look("b");
        for _ in 0..40 {
            assert_eq!(b.out(), Some(lost));
            sleep(S).await;
        }
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_server_that_does_not_say_since_when_makes_no_age_lower() {
        for is_silent in [true, false] {
            let (servers, cache) = start(1);
            let Upstream::Client(client) = &cache.0.agent else {
                panic!("no client");
            };
            servers.lose("a", S * 600, 10, 1);
            servers.lose("b", Duration::ZERO, 10, 1);
            servers.with(|w| {
                let of = if is_silent {
                    &mut w.silent
                } else {
                    &mut w.restarted
                };
                of.push("b".into());
            });
            get(&cache, service("web"), Ask::default()).await.unwrap();
            sleep(S * 50).await;
            client.prefer("a", "b");
            read_for(&cache, S * 120, |since, value, age| {
                let least = S * 649 + since;
                assert!(value == 1 && age >= least, "{is_silent} {since:?}: {age:?}");
            })
            .await;
            assert!(servers.with(|w| w.looks.contains_key("b")));
        }
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn no_call_stays_at_a_silent_server() {
        // With a change each second the entry asks without an index, else it waits.
        for is_busy in [true, false] {
            let (servers, cache) = start(1);
            let Upstream::Client(client) = &cache.0.agent else {
                panic!("no client");
            };
            get(&cache, service("web"), Ask::default()).await.unwrap();
            servers.tell(|w| w.silent.push("b".into()));
            client.prefer("a", "b");
            let moved = Instant::now();
            let (mut wrong, mut last) = (0, Duration::ZERO);
            for tenth in 0..600 {
                if tenth % 5 == 0 && (is_busy || tenth == 0) {
                    servers.change();
                }
                let (value, hit) = get(&cache, service("web"), Ask::default()).await.unwrap();
                // An entry asks at most once a second.
                let behind = servers.with(|w| w.said.value) - value;
                if hit != NOW || behind > if is_busy { 4 } else { 0 } {
                    (wrong, last) = (wrong + 1, moved.elapsed());
                }
                sleep(S / 10).await;
            }
            // 10 s for the look, and 5 s until the other server is sure.
            assert!(wrong > 0 && last < S * 17, "{is_busy} {wrong} {last:?}");
        }
    }

    // req: CACHE-001 (ruling M12-Q26)
    #[tokio::test(start_paused = true)]
    async fn older_rows_wait_after_one_answer_and_a_long_time_alone() {
        let (servers, cache) = start(1);
        servers.up(&["a"]);
        get(&cache, service("web"), Ask::default()).await.unwrap();
        servers.lose("b", Duration::ZERO, 5, 70);
        servers.with(|w| {
            w.restarted.push("b".into());
            w.lost.get_mut("b").unwrap().1.known_leader = true;
        });
        // The second time another one could answer for the first time: that one has its own 5 s.
        for alone in [Duration::ZERO, S * 60] {
            servers.up(&[]);
            sleep(alone).await;
            let before = servers.plain();
            servers.up(&["b"]);
            while servers.plain() == before {
                sleep(S / 10).await;
            }
            for tenth in 0..40 {
                let (value, hit) = get(&cache, service("web"), Ask::default()).await.unwrap();
                assert!(
                    value == 1 && hit != NOW,
                    "{alone:?} {tenth}: {value} {hit:?}"
                );
                sleep(S / 10).await;
            }
        }
        servers.tell(|w| w.lost.clear());
        sleep(S * 8).await;
        let now = get(&cache, service("web"), Ask::default()).await;
        assert_eq!(now, Ok((1, NOW)));
    }

    // req: CACHE-001 (ruling M12-Q26)
    #[tokio::test(start_paused = true)]
    async fn a_healed_server_that_just_heard_of_a_leader_replaces_nothing() {
        let (servers, cache) = start(1);
        servers.up(&["a"]);
        get(&cache, service("web"), Ask::default()).await.unwrap();
        servers.up(&[]);
        let lost = Instant::now();
        sleep(S * 5).await;
        // It heard from one a moment ago, knows none yet and has the rows from before its cut.
        servers.lose("b", Duration::ZERO, 5, 70);
        servers.up(&["b"]);
        read_for(&cache, S * 60, |_, value, age| {
            let since = lost.elapsed();
            assert!(value == 1 && age + S >= since, "{since:?}: {value} {age:?}");
        })
        .await;
        assert!(servers.with(|w| w.asked.iter().any(|(_, at, _)| at == "b")));
        // With a leader it has 5 s more, and then that counts.
        servers.with(|w| {
            w.restarted.push("b".into());
            w.lost.get_mut("b").unwrap().1.known_leader = true;
        });
        sleep(KNOWN + S * 11).await;
        let now = get(&cache, service("web"), Ask::default()).await;
        assert_eq!(now, Ok((70, NOW)));
    }

    // req: CACHE-001 (ruling M12-Q26)
    #[tokio::test(start_paused = true)]
    async fn another_server_that_says_less_has_time_to_catch_up() {
        for is_restored in [false, true] {
            let (servers, cache) = start(1);
            let Upstream::Client(client) = &cache.0.agent else {
                panic!("no client");
            };
            get(&cache, service("web"), Ask::default()).await.unwrap();
            // It was cut off, and has a leader again but not yet what it missed.
            servers.lose("b", Duration::ZERO, 5, 70);
            servers.with(|w| {
                w.restarted.push("b".into());
                w.lost.get_mut("b").unwrap().1.known_leader = true;
            });
            client.prefer("a", "b");
            let moved = Instant::now();
            let mut old = None;
            for tenth in 0..200 {
                if tenth % 5 == 0 && tenth < 30 {
                    servers.change();
                }
                if tenth == 50 && !is_restored {
                    servers.tell(|w| w.lost.clear());
                }
                let (value, hit) = get(&cache, service("web"), Ask::default()).await.unwrap();
                if value == 70 {
                    old = old.or(Some(moved.elapsed()));
                    assert_eq!(hit, NOW);
                } else if old.is_some() || tenth > 30 && tenth < 50 {
                    assert!(
                        old.is_none() && hit != NOW,
                        "{is_restored} {tenth}: {value} {hit:?}"
                    );
                }
                sleep(S / 10).await;
            }
            if is_restored {
                let old = old.unwrap();
                assert!(old > S * 5 && old < S * 9, "{old:?}");
            } else {
                assert_eq!(old, None);
                let last = servers.with(|w| w.said.value);
                let now = get(&cache, service("web"), Ask::default()).await;
                assert_eq!(now, Ok((last, NOW)));
            }
        }
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn who_may_not_look_learns_the_age_from_the_answer() {
        // The server that it begins at, or one that it comes to later. One of Consul answers with the contact
        // of when the call came, 10 s before.
        for (denies, is_consul) in [("a", false), ("a", true), ("b", false), ("b", true)] {
            let (servers, cache) = start(1);
            let Upstream::Client(client) = &cache.0.agent else {
                panic!("no client");
            };
            servers.with(|w| (w.denies, w.is_consul) = (vec![denies.into()], is_consul));
            servers.lose("a", S * 600, 10, 1);
            servers.lose("b", S * 600, 10, 1);
            let lost = Instant::now() - S * 600;
            get(&cache, service("web"), Ask::default()).await.unwrap();
            sleep(S * 55).await;
            client.prefer("a", denies);
            let low = if is_consul { S * 11 } else { S };
            read_for(&cache, S * 400, |_, value, age| {
                let since = lost.elapsed();
                let is_right = age + low >= since && age <= since + S;
                assert!(
                    value == 1 && is_right,
                    "{denies} {is_consul} {since:?}: {age:?}"
                );
            })
            .await;
            servers.tell(|w| w.lost.clear());
            servers.change();
            sleep(KNOWN).await;
            let now = get(&cache, service("web"), Ask::default()).await;
            assert_eq!(now, Ok((2, NOW)), "{denies} {is_consul}");
        }
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn an_old_loss_says_nothing_of_a_fresh_answer() {
        let (servers, cache) = start(1);
        servers.up(&["a"]);
        get(&cache, service("web"), Ask::default()).await.unwrap();
        servers.lose("a", Duration::ZERO, 10, 1);
        // Until nobody reads it any more, and an hour more.
        sleep(UNUSED + S * 3600).await;
        assert_eq!(cache.figures().following, 0);
        servers.tell(|w| w.lost.clear());
        get(&cache, service("web"), Ask::default()).await.unwrap();
        sleep(S / 2).await;
        let read = get(&cache, service("web"), Ask::default()).await;
        assert_eq!(read, Ok((1, NOW)));
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn new_users_in_an_outage_ask_no_other_server_more_often() {
        let (servers, cache) = start(1);
        let Upstream::Client(client) = &cache.0.agent else {
            panic!("no client");
        };
        servers.lose("a", Duration::ZERO, 10, 1);
        servers.lose("b", Duration::ZERO, 10, 1);
        let look = client.look("a");
        sleep(S * 70).await;
        let before = servers.with(|w| w.looks.get("b").copied());
        for _ in 0..3000 {
            look.again();
            sleep(S / 10).await;
        }
        let looks = servers.with(|w| w.looks.get("b").copied()).unwrap() - before.unwrap();
        assert!((9..=11).contains(&looks), "{looks}");
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn an_older_answer_of_a_server_without_a_leader_replaces_none() {
        let (servers, cache) = start(1);
        get(&cache, service("web"), Ask::default()).await.unwrap();
        sleep(S * 100).await;
        servers.lose("b", S * 600, 5, 7);
        servers.up(&["b"]);
        read_for(&cache, S * 400, |since, value, age| {
            assert!(value == 1 && age + S >= since, "{since:?}: {value} {age:?}");
        })
        .await;
        // A newer one does, and one of a server with a leader in any case, as after a restore.
        servers.lose("b", S * 300, 11, 8);
        sleep(KNOWN).await;
        let (value, hit) = get(&cache, service("web"), Ask::default()).await.unwrap();
        let Hit::Hit { age } = hit else {
            panic!("{hit:?}");
        };
        // No look saw it in contact, so nobody knows whether it had caught up 300 s ago.
        assert!(value == 8 && age >= S * 300, "{value} {age:?}");
        servers.set(4);
        servers.tell(|w| w.lost.clear());
        sleep(KNOWN).await;
        let now = get(&cache, service("web"), Ask::default()).await;
        assert_eq!(now, Ok((2, NOW)));
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn what_was_set_aside_comes_once_its_server_is_sure() {
        // Whenever the restore comes.
        for later in 0..12 {
            let (servers, cache) = start(1);
            servers.up(&["a"]);
            get(&cache, service("web"), Ask::default()).await.unwrap();
            servers.lose("a", Duration::ZERO, 10, 1);
            sleep(S * 71).await;
            // It has a leader again, which the next change tells, and is restored to a lower index.
            servers.tell(|w| w.lost.clear());
            servers.change();
            let back = Instant::now();
            sleep(S / 2 * later).await;
            servers.restore(4);
            while get(&cache, service("web"), Ask::default()).await != Ok((3, NOW)) {
                // A look each time at once and after 5 s, and then the answer again.
                assert!(back.elapsed() < S * 9, "{later}");
                sleep(S / 10).await;
            }
        }
    }

    // req: CACHE-001 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_server_that_was_cut_off_too_is_not_sure_at_its_first_answer() {
        let (servers, cache) = start(1);
        get(&cache, service("web"), Ask::default()).await.unwrap();
        servers.tell(|w| w.silent.extend(["a", "b"].map(str::to_owned)));
        sleep(S * 70).await;
        servers.tell(|w| w.silent.retain(|s| s == "a"));
        servers.change();
        let (mut sure, mut first) = (None, None);
        let back = Instant::now();
        while back.elapsed() < S * 60 {
            let (value, hit) = get(&cache, service("web"), Ask::default()).await.unwrap();
            first = first.or((value == 2).then(Instant::now));
            sure = sure.or((hit == NOW).then(Instant::now));
            assert!(
                sure.is_none() || (value, hit) == (2, NOW),
                "{value} {hit:?}"
            );
            sleep(S / 20).await;
        }
        // The second look comes 5 s after the first.
        let doubt = sure.unwrap() - first.unwrap();
        assert!(doubt >= S * 4 && doubt < S * 7, "{doubt:?}");
    }

    // req: CACHE-001
    #[tokio::test(start_paused = true)]
    async fn ten_first_reads_are_one_call() {
        let (servers, cache) = start(1);
        servers.with(|w| w.slow = S);
        let ten = async |request: &Request, ask, first_leaves| {
            let before = servers.plain();
            let mut readers = JoinSet::new();
            for i in 0..10 {
                let (cache, request) = (cache.clone(), request.clone());
                let read = readers.spawn(async move { get(&cache, request, ask).await });
                tokio::task::yield_now().await;
                if i == 0 && first_leaves {
                    read.abort();
                }
            }
            let mut answers = Vec::new();
            while let Some(answer) = readers.join_next().await {
                answers.extend(answer.ok());
            }
            assert_eq!(answers.len(), if first_leaves { 9 } else { 10 });
            assert!(answers.iter().all(|a| *a == answers[0]));
            (servers.plain() - before, answers.remove(0))
        };
        for request in [service("web"), query("q", "")] {
            servers.fail(Some("boom"));
            let (calls, answer) = ten(&request, Ask::default(), false).await;
            assert_eq!(calls, 1);
            assert_eq!(answer, Err("rpc error making call: boom".to_owned()));
            servers.fail(None);
            // The error is not kept.
            assert_eq!(cache.figures().following + cache.figures().kept, 0);
            let (calls, answer) = ten(&request, Ask::default(), true).await;
            assert_eq!((calls, answer), (1, Ok((1, Hit::Miss))));
            let read = get(&cache, request, Ask::default()).await.unwrap();
            assert!(matches!(read.1, Hit::Hit { .. }));
            cache.0.lock().following = Entries::default();
            cache.0.lock().kept = Entries::default();
        }
        // cache.md §2: of what is kept each of them makes its own.
        for request in [query("q", ""), query("r", "")] {
            get(&cache, query("q", ""), Ask::default()).await.unwrap();
            let (calls, answer) = ten(&request, with("max-age=0"), false).await;
            assert_eq!((calls, answer), (10, Ok((1, Hit::Miss))));
        }
        // Too old for all: one call.
        sleep(S * 5).await;
        let (calls, _) = ten(&query("q", ""), with("max-age=2"), false).await;
        assert_eq!(calls, 1);
    }

    // req: CACHE-001, PQ-001 (rulings M12-Q2, Q4)
    #[tokio::test(start_paused = true)]
    async fn a_kept_answer_goes_out_by_its_age() {
        let (servers, cache) = start(1);
        let read = |ask| get(&cache, query("q", ""), ask);
        assert_eq!(read(Ask::default()).await, Ok((1, Hit::Miss)));
        servers.change();
        sleep(S * 5).await;
        assert_eq!(read(Ask::default()).await, Ok((1, aged(S * 5))));
        assert_eq!(read(with("max-age=5")).await, Ok((1, aged(S * 5))));
        // It never waits.
        assert_eq!(read(index(900, S)).await, Ok((1, aged(S * 5))));
        assert_eq!(read(with("max-age=4")).await, Ok((2, Hit::Miss)));
        sleep(S).await;
        // The new one took its place.
        assert_eq!(read(Ask::default()).await, Ok((2, aged(S))));
        servers.fail(Some(NO_LEADER));
        assert!(read(with("max-age=0")).await.is_err());
        let rescued = read(with("max-age=0, stale-if-error=1")).await;
        assert_eq!(rescued, Ok((2, aged(S))));
        assert_eq!(read(Ask::default()).await, Ok((2, aged(S))));
        servers.fail(Some("Query not found"));
        let gone = with("max-age=0, stale-if-error=60");
        assert!(read(gone).await.is_err());
        assert_eq!(cache.figures().kept, 0);
        assert_eq!(cache.figures().bytes, 0);
    }

    // req: CACHE-001, SEC-004 (ruling M12-Q18)
    #[tokio::test(start_paused = true)]
    async fn a_refusal_ends_what_was_there() {
        let old = with("max-age=0, stale-if-error=600");
        for (error, is_kept) in [
            ("ACL not found", false),
            ("rpc error making call: ACL not found", false),
            ("Permission denied: token lacks permission", false),
            ("Query not found", false),
            ("a bad request", false),
            (NO_LEADER, true),
            (NO_PATH, true),
            (STOPPED, true),
        ] {
            let text = format!("rpc error making call: {error}");
            // The call that is out gets it, and the readers that wait.
            let (servers, cache) = start(1);
            get(&cache, service("web"), Ask::default()).await.unwrap();
            let waits = {
                let cache = cache.clone();
                tokio::spawn(async move { get(&cache, service("web"), index(10, S * 60)).await })
            };
            sleep(S * 2).await;
            servers.fail(Some(error));
            servers.tell(|w| w.woken += 1);
            sleep(S * 2).await;
            assert_eq!(cache.figures().following, usize::from(is_kept), "{error}");
            assert_eq!(waits.is_finished(), !is_kept, "{error}");
            for ask in [Ask::default(), old] {
                let read = get(&cache, service("web"), ask).await;
                if is_kept {
                    assert!(
                        matches!(read, Ok((1, Hit::Hit { .. }))),
                        "{error}: {read:?}"
                    );
                } else {
                    assert_eq!(read, Err(text.clone()));
                }
            }
            if is_kept {
                waits.abort();
            } else {
                assert_eq!(waits.await.unwrap(), Err(text.clone()));
                assert_eq!(cache.figures().bytes, 0);
            }
            servers.fail(None);
            sleep(S * 30).await;
            let read = get(&cache, service("web"), Ask::default()).await;
            assert_eq!(read, Ok((1, if is_kept { NOW } else { Hit::Miss })));

            // A reader asks by itself.
            servers.with(|w| w.said.last_contact = 1_000_000_000);
            servers.tell(|w| {
                w.said.known_leader = false;
                w.woken += 1;
            });
            sleep(S).await;
            get(&cache, query("q", ""), Ask::default()).await.unwrap();
            let all = cache.figures().following + cache.figures().kept;
            assert_eq!(all, 2);
            sleep(S).await;
            servers.fail(Some(error));
            for request in [service("web"), query("q", "")] {
                for ask in [old, Ask::default()] {
                    let read = get(&cache, request.clone(), ask).await;
                    if is_kept {
                        assert!(
                            matches!(read, Ok((1, Hit::Hit { .. }))),
                            "{error}: {read:?}"
                        );
                    } else {
                        assert_eq!(read, Err(text.clone()));
                    }
                }
            }
            let left = cache.figures().following + cache.figures().kept;
            assert_eq!(left, if is_kept { 2 } else { 0 }, "{error}");
        }
    }

    // req: CACHE-001, SEC-004 (rulings M12-Q18, Q19)
    #[tokio::test(start_paused = true)]
    async fn a_refusal_beside_an_entry_ends_it() {
        let consistent = |mut request| {
            match &mut request {
                Request::CatalogServiceNodes(r) => r.require_consistent = true,
                Request::PreparedQueryExecute(r) => r.require_consistent = true,
                _ => panic!("another request"),
            }
            request
        };
        let web = || service("web");
        let q = || query("q", "");
        for (kept, asked) in [
            (web(), web()),
            (web(), consistent(web())),
            (q(), q()),
            (q(), consistent(q())),
        ] {
            for (error, stays) in [("Permission denied", false), (NO_LEADER, true)] {
                let (servers, cache) = start(1);
                for request in [kept.clone(), service("other"), query("other", "")] {
                    get(&cache, request, Ask::default()).await.unwrap();
                }
                sleep(S).await;
                servers.fail(Some(error));
                assert!(cache.past(asked.clone(), ME).await.is_err());
                let figures = cache.figures();
                assert_eq!(figures.following + figures.kept, 2 + usize::from(stays));
                let read = get(&cache, kept.clone(), with("stale-if-error=99")).await;
                assert_eq!(read.is_ok(), stays, "{error}: {read:?}");
            }
        }
        // The same of a reader who finds the entry too old, while the call of that waits.
        for (error, stays) in [("Permission denied", 0), (NO_LEADER, 1)] {
            let (servers, cache) = start(1);
            servers.with(|w| {
                w.said.known_leader = false;
                w.said.last_contact = 1_000_000_000;
            });
            get(&cache, web(), Ask::default()).await.unwrap();
            sleep(S).await;
            servers.fail(Some(error));
            let read = get(&cache, web(), with("max-age=0")).await;
            assert!(read.is_err());
            assert_eq!(cache.figures().following, stays, "{error}");
        }
    }

    // req: CACHE-001 (ruling M12-Q20)
    #[tokio::test(start_paused = true)]
    async fn another_error_beside_an_entry_has_it_look_again() {
        let entries = |cache: &Cache| {
            let figures = cache.figures();
            figures.following + figures.kept
        };
        for kept in [service("web"), query("q", "")] {
            // The call of the entry does as well, or it does not.
            for (goes_on, reads) in [(true, 1), (false, 100)] {
                let (servers, cache) = start(1);
                get(&cache, kept.clone(), Ask::default()).await.unwrap();
                sleep(S * 2).await;
                servers.fail(Some("a text that nobody knows"));
                let before = servers.plain();
                for _ in 0..reads {
                    assert!(cache.past(kept.clone(), ME).await.is_err());
                }
                if goes_on {
                    // Before the look, which comes at once.
                    servers.fail(None);
                }
                sleep(S * 2).await;
                assert_eq!(entries(&cache), usize::from(goes_on), "{goes_on}");
                // One look for all who failed, not one for each.
                let looks = servers.plain() - before - reads;
                assert!((1..=2).contains(&looks), "{looks}");
            }
        }
    }

    // req: CACHE-001 (ruling M12-Q20)
    #[tokio::test(start_paused = true)]
    async fn a_node_that_goes_is_no_restore() {
        let (servers, cache) = start(1);
        servers.set(50);
        let node = Request::CatalogNodeServices(Box::new(NodeSpecificRequest {
            node: "n1".into(),
            ..NodeSpecificRequest::default()
        }));
        get(&cache, node.clone(), Ask::default()).await.unwrap();
        for i in 0..200 {
            let request = service(&format!("s{i}"));
            get(&cache, request, Ask::default()).await.unwrap();
        }
        sleep(S * 5).await;
        let before = servers.plain();
        servers.tell(|w| w.node_gone = true);
        sleep(S * 10).await;
        // The entry of the node alone looks.
        let looks = servers.plain() - before;
        assert!((1..=4).contains(&looks), "{looks}");
        assert_eq!(cache.figures().following, 201);
    }

    impl Servers {
        /// All who wait get the answer there was, and the index is `index` only `after` that.
        fn restore_late(&self, index: u64, after: Duration) {
            self.tell(|w| w.woken += 1);
            let servers = self.clone();
            tokio::spawn(async move {
                sleep(after).await;
                servers.set(index);
            });
        }
    }

    // req: CACHE-001 (ruling M12-Q19)
    #[tokio::test(start_paused = true)]
    async fn a_restore_after_the_wake_is_seen() {
        for (after, seen) in [(5, 1100), (300, 1100), (3000, 5100)] {
            let (servers, cache) = start(1);
            let all: Vec<_> = (0..20).map(|i| service(&format!("s{i}"))).collect();
            for request in &all {
                get(&cache, request.clone(), Ask::default()).await.unwrap();
            }
            sleep(S * 2).await;
            servers.restore_late(3, Duration::from_millis(after));
            sleep(Duration::from_millis(seen)).await;
            for request in &all {
                let read = get(&cache, request.clone(), Ask::default()).await;
                assert_eq!(read, Ok((2, NOW)), "{after} ms after the wake");
            }
        }
    }

    // req: CACHE-001 (ruling M12-Q19)
    #[tokio::test(start_paused = true)]
    async fn a_restore_between_two_calls_is_seen() {
        for (others, seen) in [(1, S * 2), (0, S * 301)] {
            let (servers, cache) = start(1);
            for i in 0..others {
                get(&cache, service(&format!("s{i}")), Ask::default())
                    .await
                    .unwrap();
            }
            sleep(S * 2).await;
            servers.with(|w| w.slow = Duration::from_millis(100));
            get(&cache, service("web"), Ask::default()).await.unwrap();
            // Its blocking call is on its way.
            sleep(Duration::from_millis(50)).await;
            assert_eq!(servers.waiting(), others);
            servers.restore(3);
            sleep(seen).await;
            let read = get(&cache, service("web"), Ask::default()).await;
            assert_eq!(read, Ok((2, NOW)), "{others} others");
        }
    }

    // req: CACHE-001, SEC-007 (ruling M12-Q19)
    #[tokio::test(start_paused = true)]
    async fn a_restore_makes_no_busy_loop() {
        let of = |many: usize| {
            let (servers, cache) = start(1);
            async move {
                for i in 0..many {
                    get(&cache, service(&format!("s{i}")), Ask::default())
                        .await
                        .unwrap();
                }
                sleep(S * 2).await;
                let before = servers.with(|w| w.asked.len());
                let calls = {
                    let servers = servers.clone();
                    move || servers.with(|w| w.asked.len()) - before
                };
                (servers, cache, calls)
            }
        };
        // The new state never comes: the look, those after 1 and 5 s, and the call that waits.
        let (servers, _cache, calls) = of(20).await;
        servers.tell(|w| w.woken += 1);
        sleep(S * 200).await;
        assert_eq!(calls(), 20 * 4);
        // It stays low.
        let (servers, _cache, calls) = of(20).await;
        servers.restore(3);
        sleep(S * 200).await;
        assert!(calls() <= 20 * 6, "{}", calls());
        // It falls again and again.
        let (servers, _cache, calls) = of(20).await;
        servers.with(|w| w.said.index = 5000);
        for i in 0..100 {
            servers.restore(4000 - i);
            sleep(Duration::from_millis(100)).await;
        }
        assert!(calls() <= 20 * 10 * 3, "{}", calls());
        // One that wakes at once each time.
        let (servers, _cache, calls) = of(1).await;
        for _ in 0..1000 {
            servers.tell(|w| w.woken += 1);
            sleep(Duration::from_millis(10)).await;
        }
        assert!(calls() <= 10 * 3, "{}", calls());
    }

    // req: CACHE-001, SEC-007 (ruling M12-Q11)
    #[tokio::test(start_paused = true)]
    async fn who_waits_at_a_server_holds_no_answer() {
        let (servers, cache) = start(1);
        let web = |ask| {
            let cache = cache.clone();
            tokio::spawn(async move { get(&cache, service("web"), ask).await })
        };
        let entry = || {
            let places = cache.0.lock();
            Arc::downgrade(&places.following.all.values().next().unwrap().told)
        };
        web(Ask::default()).await.unwrap().unwrap();
        // It grows above the bound, so the entry ends, and the reader waits for a later one.
        let told = entry();
        let mut seen = told.upgrade().unwrap().subscribe();
        let waits = web(index(11, S * 60));
        sleep(S * 2).await;
        servers.with(|w| w.said.pad = "p".repeat(ENTRY));
        servers.change();
        seen.changed().await.unwrap();
        let stored = Arc::downgrade(&seen.borrow().state.as_ref().unwrap().body.stored);
        drop(seen);
        sleep(S * 2).await;
        assert!(!waits.is_finished());
        assert_eq!((told.strong_count(), stored.strong_count()), (0, 0));
        waits.abort();

        // One is there and too old, and its reader waits at a server when it goes.
        servers.with(|w| {
            w.said.pad.clear();
            w.said.known_leader = false;
            w.said.last_contact = 1_000_000_000;
        });
        for control in ["max-age=0", "max-age=0, stale-if-error=60"] {
            web(Ask::default()).await.unwrap().unwrap();
            let told = entry();
            let waits = web(Ask {
                control: with(control).control,
                ..index(11, S * 60)
            });
            sleep(S).await;
            assert!(!waits.is_finished());
            cache.0.lock().following = Entries::default();
            sleep(S).await;
            assert!(!waits.is_finished());
            assert_eq!(told.strong_count(), 0, "{control}");
            assert_eq!(cache.figures().bytes, 0, "{control}");
            waits.abort();
        }
    }

    // req: CACHE-001, BQ-3
    #[tokio::test(start_paused = true)]
    async fn waits_as_recorded() {
        let (servers, cache) = start(1);
        let spawn = |ask| {
            let cache = cache.clone();
            tokio::spawn(async move { get(&cache, service("web"), ask).await })
        };
        let read = |ask| get(&cache, service("web"), ask);
        // cache.md §3: below the index of the entry at once, first or not.
        assert_eq!(read(index(9, S * 60)).await, Ok((1, Hit::Miss)));
        assert_eq!(read(index(9, S * 60)).await, Ok((1, NOW)));
        // Equal or above: until the time is over, then a MISS.
        for at in [10, 11] {
            let start = Instant::now();
            assert_eq!(read(index(at, S * 16)).await, Ok((1, Hit::Miss)));
            let took = start.elapsed();
            assert!(took >= S * 16 && took <= S * 17, "{took:?}");
        }
        // Or until a change.
        let (waits, waits_more) = (spawn(index(10, S * 60)), spawn(index(11, S * 60)));
        sleep(S * 2).await;
        servers.change();
        let start = Instant::now();
        assert_eq!(waits.await.unwrap(), Ok((2, Hit::Miss)));
        assert_eq!(start.elapsed(), Duration::ZERO);
        sleep(S * 2).await;
        servers.change();
        assert_eq!(waits_more.await.unwrap(), Ok((3, Hit::Miss)));
        // Or until what was seen goes away, as after a restore.
        let waits = spawn(index(12, S * 60));
        sleep(S * 2).await;
        servers.restore(3);
        assert_eq!(waits.await.unwrap(), Ok((4, Hit::Miss)));
        sleep(S * 2).await;
        // Without contact the old one with its age.
        let start = Instant::now();
        servers.up(&[]);
        let waits = read(index(3, S * 16)).await;
        assert_eq!(waits, Ok((4, aged(start.elapsed()))));
        servers.up(&["a"]);
        sleep(S * 30).await;
        let waits = spawn(index(3, S * 60));
        sleep(S * 2).await;
        cache.stop();
        assert!(matches!(waits.await.unwrap(), Ok((4, _))));
        sleep(S * 2).await;
        assert_eq!(servers.waiting(), 0);
        // What it has still answers, and is not taken for new; what it has not comes from a server.
        assert_eq!(read(Ask::default()).await, Ok((4, aged(S * 2))));
        let other = get(&cache, service("other"), Ask::default());
        assert_eq!(other.await, Ok((4, Hit::Miss)));
        assert_eq!(cache.figures().calls, 0);
    }

    // req: CACHE-001, SEC-004 (ruling M12-Q9)
    #[tokio::test(start_paused = true)]
    async fn tokens_share_nothing() {
        let (_servers, cache) = start(1);
        let mut readers = JoinSet::new();
        for i in 0..200 {
            let cache = cache.clone();
            readers.spawn(async move {
                let token = format!("t{}", i % 5);
                let request = if i % 2 == 0 {
                    services(&token, "")
                } else {
                    query("q", &token)
                };
                let answer = cache.read(request, Ask::default(), ME).await.unwrap();
                assert_eq!(said(answer).1, token);
            });
        }
        while let Some(done) = readers.join_next().await {
            done.unwrap();
        }
        let Figures {
            following, kept, ..
        } = cache.figures();
        assert_eq!((following, kept), (5, 5));
    }

    /// Reads all of `used` and says that each was there.
    async fn use_all(cache: &Cache, used: &[Request]) {
        for request in used {
            let (_, hit) = get(cache, request.clone(), Ask::default()).await.unwrap();
            assert_eq!(hit, NOW);
        }
    }

    // req: CACHE-001, SEC-007 (ruling M12-Q11)
    #[tokio::test(start_paused = true)]
    async fn a_flood_moves_nobody_out() {
        let (servers, cache) = start(1);
        servers.with(|w| w.is_flood = true);
        let used: Vec<_> = (0..200).map(|i| service(&format!("s{i}"))).collect();
        for request in &used {
            get(&cache, request.clone(), Ask::default()).await.unwrap();
        }
        let mut before = servers.plain();
        for round in 0..50 {
            for i in 0..2000 {
                let filter = format!("{round} {i}");
                let answer = get(&cache, services("", &filter), Ask::default()).await;
                assert_eq!(answer, Ok((1, Hit::Miss)));
                let now = cache.figures();
                assert!(now.following <= FOLLOWING && now.bytes <= BYTES);
                assert!(now.calls <= FOLLOWING);
            }
            assert_eq!(servers.plain() - before, 2000);
            sleep(S * 30).await;
            use_all(&cache, &used).await;
            before = servers.plain();
        }
        // The other kind, too: who is first stays, and later has it without a server (ruling M12-Q19).
        for i in 0..KEPT * 3 {
            let of_flood = query(&format!("q{i}"), "");
            get(&cache, of_flood, Ask::default()).await.unwrap();
        }
        assert_eq!(cache.figures().kept, KEPT);
        assert_eq!(servers.plain() - before, KEPT * 3);
        use_all(&cache, &used).await;
        let first = || get(&cache, query("q0", ""), Ask::default());
        assert!(matches!(first().await, Ok((1, Hit::Hit { .. }))));
        sleep(Duration::from_secs(59)).await;
        assert!(matches!(first().await, Ok((1, Hit::Hit { .. }))));
        sleep(S).await;
        // The others were not read for a minute.
        let before = servers.plain();
        for i in 0..KEPT * 2 {
            let of_flood = query(&format!("r{i}"), "");
            get(&cache, of_flood, Ask::default()).await.unwrap();
        }
        assert_eq!(servers.plain() - before, KEPT * 2);
        servers.fail(Some(NO_LEADER));
        for name in ["q0", "r0"] {
            let read = get(
                &cache,
                query(name, ""),
                with("max-age=0, stale-if-error=99"),
            );
            assert!(matches!(read.await, Ok((1, Hit::Hit { .. }))), "{name}");
        }
    }

    // req: CACHE-001, SEC-007 (ruling M12-Q11)
    #[tokio::test(start_paused = true)]
    async fn what_is_large_counts() {
        let (servers, cache) = start(1);
        let used: Vec<_> = (0..20).map(|i| service(&format!("s{i}"))).collect();
        for request in &used {
            get(&cache, request.clone(), Ask::default()).await.unwrap();
        }
        // Keys.
        for i in 0..800 {
            let long = format!("{i}{}", "q".repeat(200_000));
            let answer = get(&cache, query(&long, ""), Ask::default()).await;
            assert_eq!(answer, Ok((1, Hit::Miss)));
            assert!(cache.figures().bytes <= BYTES);
        }
        assert!(cache.figures().bytes > BYTES - (1 << 20));
        assert!(cache.figures().kept < 700);
        sleep(S * 59).await;
        use_all(&cache, &used).await;
        sleep(S).await;
        // Answers. They take the places of the keys, which are unread for a minute now.
        let pad = |n| servers.with(|w| w.said.pad = "p".repeat(n));
        pad(ENTRY - 1000);
        for i in 0..20 {
            let before = servers.plain();
            let request = || services("", &i.to_string());
            for _ in 0..2 {
                get(&cache, request(), Ask::default()).await.unwrap();
                assert!(cache.figures().bytes <= BYTES);
            }
            let has_room = i < 15;
            assert_eq!(
                servers.plain() - before,
                if has_room { 1 } else { 2 },
                "{i}"
            );
        }
        use_all(&cache, &used).await;
        assert_eq!(cache.figures().following, 35);
        // One above the bound is an answer, and is not kept.
        sleep(IN_USE).await;
        use_all(&cache, &used).await;
        pad(ENTRY);
        for request in [services("", "x"), query("x", "")] {
            for _ in 0..2 {
                let before = servers.plain();
                let answer = get(&cache, request.clone(), Ask::default()).await;
                assert_eq!(answer, Ok((1, Hit::Miss)));
                assert_eq!(servers.plain() - before, 1);
            }
        }
        // One that grows above it goes, and whoever waits for its change gets that.
        let waits = {
            let cache = cache.clone();
            tokio::spawn(async move { get(&cache, service("s0"), index(10, S * 60)).await })
        };
        sleep(S).await;
        servers.change();
        assert_eq!(waits.await.unwrap(), Ok((2, Hit::Miss)));
        // They have no room all at once, so some are asked for again.
        sleep(AGAIN_MOST).await;
        assert_eq!(cache.figures().following, 0);
        // And whoever waits for more goes to a server.
        let waits = {
            let cache = cache.clone();
            tokio::spawn(async move { get(&cache, service("s0"), index(11, S * 60)).await })
        };
        sleep(S * 2).await;
        servers.change();
        assert_eq!(waits.await.unwrap(), Ok((3, Hit::Miss)));
    }

    // req: CACHE-001, SEC-007 (ruling M12-Q19)
    #[tokio::test(start_paused = true)]
    async fn large_answers_that_change_together_fail_nobody() {
        let (servers, cache) = start(1);
        let nodes = || Request::CatalogListNodes(Box::default());
        let pad = |n| servers.with(|w| w.said.pad = "p".repeat(n));
        let of = |i: u32| service(&format!("s{i}"));
        for i in 0..40 {
            get(&cache, of(i), Ask::default()).await.unwrap();
        }
        for (round, size) in [(1, 3 << 20), (2, 8 << 20)] {
            // Programs that have nothing to do with the cache, and one that waits for an entry.
            let mut programs = JoinSet::new();
            for request in (0..10).map(|_| nodes()).chain([of(0)]) {
                let cache = cache.clone();
                programs.spawn(async move { get(&cache, request, index(9 + round, S * 60)).await });
            }
            sleep(S * 2).await;
            pad(size);
            servers.change();
            while let Some(program) = programs.join_next().await {
                assert_eq!(program.unwrap(), Ok((round + 1, Hit::Miss)));
            }
            sleep(AGAIN_MOST).await;
            for i in 0..40 {
                // There or, without room in the cache, from a server.
                let (value, _) = get(&cache, of(i), Ask::default()).await.unwrap();
                assert_eq!(value, round + 1, "s{i}");
            }
            let is_kept = cache.figures().following;
            assert!(
                if round == 1 {
                    is_kept > 30
                } else {
                    is_kept < 40
                },
                "{is_kept}"
            );
        }
    }

    // req: CACHE-001 (ruling M12-Q11)
    #[tokio::test(start_paused = true)]
    async fn unused_entries_end() {
        let (servers, cache) = start(1);
        for request in [service("a"), service("b"), query("q", ""), datacenters()] {
            get(&cache, request, Ask::default()).await.unwrap();
        }
        let waits = {
            let cache = cache.clone();
            tokio::spawn(async move {
                for _ in 0..3 {
                    get(&cache, service("a"), index(10, S * 600)).await.unwrap();
                }
            })
        };
        sleep(S * 1199).await;
        let two = Figures {
            following: 2,
            kept: 2,
            ..cache.figures()
        };
        assert_eq!(cache.figures(), two);
        sleep(IN_USE + S).await;
        let now = cache.figures();
        assert_eq!((now.following, now.kept, now.calls), (1, 0, 1));
        assert_eq!(servers.waiting(), 1);
        waits.await.unwrap();
        sleep(UNUSED + IN_USE).await;
        let none = Figures {
            following: 0,
            kept: 0,
            calls: 0,
            views: 0,
            fed_by_calls: 0,
            bytes: 0,
        };
        assert_eq!(cache.figures(), none);
        assert_eq!(servers.waiting(), 0);
        // One that nobody holds any more asks nothing.
        get(&cache, service("a"), Ask::default()).await.unwrap();
        sleep(S).await;
        assert_eq!(servers.waiting(), 1);
        drop(cache);
        sleep(S).await;
        assert_eq!(servers.waiting(), 0);
    }

    // req: CACHE-001 (ruling M12-Q11)
    #[tokio::test(start_paused = true)]
    async fn under_steady_writes_one_call_a_second() {
        let (servers, cache) = start(1);
        let read = || get(&cache, service("web"), Ask::default());
        read().await.unwrap();
        sleep(S * 5).await;
        // One change after a quiet time is there at once.
        servers.change();
        sleep(Duration::from_millis(1)).await;
        assert_eq!(read().await, Ok((2, NOW)));
        sleep(S * 5).await;
        let before = servers.with(|w| w.asked.len());
        for _ in 0..1000 {
            servers.change();
            sleep(Duration::from_millis(20)).await;
        }
        let calls = servers.with(|w| w.asked.len()) - before;
        assert!((18..=22).contains(&calls), "{calls}");
        sleep(S).await;
        assert_eq!(read().await, Ok((1002, NOW)));
    }

    // req: CACHE-001 (ruling M12-Q1)
    #[tokio::test(start_paused = true)]
    async fn a_failure_is_tried_again_ever_more_slowly() {
        let (servers, cache) = start(1);
        get(&cache, service("web"), Ask::default()).await.unwrap();
        sleep(S).await;
        servers.fail(Some(NO_LEADER));
        servers.tell(|w| w.woken += 1);
        sleep(S * 300).await;
        let at = servers.with(|w| w.asked.iter().map(|a| a.0).collect::<Vec<_>>());
        let pauses: Vec<_> = at.windows(2).skip(1).map(|w| w[1] - w[0]).collect();
        let ms = Duration::from_millis;
        assert!(pauses[0] >= S && pauses[0] <= S + ms(5), "{pauses:?}");
        for (i, pause) in pauses[1..].iter().enumerate() {
            let least = (ms(200) * (1 << i.min(10))).min(S * 20);
            let most = (least * 2).min(S * 30) + ms(5);
            assert!(*pause >= least && *pause <= most, "{i}: {pauses:?}");
        }
        assert!(pauses.len() > 15, "{pauses:?}");
        // For as long as the entry lives.
        servers.fail(None);
        servers.change();
        sleep(S * 31).await;
        let read = get(&cache, service("web"), Ask::default());
        assert_eq!(read.await, Ok((2, NOW)));
    }

    // req: CACHE-001 (ruling M12-Q1)
    #[tokio::test(start_paused = true)]
    async fn a_found_server_ends_the_pause() {
        let (servers, cache) = start(1);
        get(&cache, service("web"), Ask::default()).await.unwrap();
        let Upstream::Client(client) = &cache.0.agent else {
            panic!("no client");
        };
        sleep(S).await;
        client.known(&[]);
        servers.up(&[]);
        sleep(S * 200).await;
        let none = get(&cache, service("other"), Ask::default()).await;
        assert_eq!(none, Err(NO_SERVERS.to_owned()));
        servers.up(&["b"]);
        servers.change();
        client.known(&["b"]);
        sleep(Duration::from_millis(10)).await;
        let read = get(&cache, service("web"), Ask::default());
        assert_eq!(read.await, Ok((2, NOW)));
    }

    // req: CACHE-001 (ruling M12-Q1)
    #[tokio::test(start_paused = true)]
    async fn another_server_goes_on() {
        let (servers, cache) = start(1);
        let all: Vec<_> = (0..FOLLOWING).map(|i| service(&format!("s{i}"))).collect();
        for request in &all {
            get(&cache, request.clone(), Ask::default()).await.unwrap();
        }
        sleep(S).await;
        assert_eq!(servers.waiting(), FOLLOWING);
        let before = servers.with(|w| w.asked.len());
        let died = Instant::now();
        servers.up(&["b"]);
        for _ in 0..20 {
            for request in &all {
                let (value, _) = get(&cache, request.clone(), Ask::default()).await.unwrap();
                assert_eq!(value, 1);
            }
            sleep(Duration::from_millis(100)).await;
        }
        use_all(&cache, &all).await;
        assert_eq!(servers.waiting(), FOLLOWING);
        servers.with(|w| {
            let new = &w.asked[before..];
            assert_eq!(new.len(), FOLLOWING * 2);
            assert!(new.iter().all(|(_, at, _)| at == "b"));
            for tenth in 0..10 {
                let from = died + S * tenth / 10;
                let within = |at: &Instant| *at >= from && *at < from + S / 10;
                let calls = new.iter().filter(|(at, ..)| within(at)).count();
                assert!((10..120).contains(&calls), "{tenth}: {calls}");
            }
        });
    }

    // req: CACHE-001 (ruling M12-Q15)
    #[tokio::test(start_paused = true)]
    async fn a_server_remembers_what_was_asked_of_it() {
        let mut seen = Recent::default();
        assert!(!seen.again(1) && seen.again(1));
        sleep(S * 1199).await;
        assert!(seen.again(1));
        sleep(UNUSED).await;
        assert!(!seen.again(1));
        for i in 2..=SEEN as u64 {
            assert!(!seen.again(i));
        }
        sleep(S).await;
        assert!(seen.again(1));
        // The one before is the oldest now.
        sleep(S).await;
        assert!(!seen.again(0) && seen.again(1) && !seen.again(2));
        assert_eq!((seen.all.len(), seen.by_time.len()), (SEEN, SEEN));
    }

    // req: CACHE-001
    #[tokio::test(start_paused = true)]
    async fn what_is_not_kept_goes_past() {
        let (servers, cache) = start(1);
        let nodes = || Request::CatalogListNodes(Box::default());
        for calls in 1..=2 {
            let read = get(&cache, nodes(), Ask::default()).await;
            assert_eq!(read, Ok((1, Hit::Miss)));
            assert_eq!(servers.plain(), calls);
        }
        let start = Instant::now();
        let read = get(&cache, nodes(), index(10, S * 16)).await;
        assert_eq!(read, Ok((1, Hit::Miss)));
        assert!(start.elapsed() >= S * 16);
        // It is asked as it was, not with `AllowStale`.
        servers.with(|w| assert!(w.asked.iter().all(|a| !a.2.allow_stale)));
        assert_eq!(cache.figures().following + cache.figures().kept, 0);
    }
}
