//! The instances of a service, whoever asks for them (CACHE-002, ruling M12-Q8): one subscription feeds
//! them, and each reader takes his tags and his filter from the same rows. Where a stream does not come,
//! blocking calls feed them (ruling M12-Q14).

use std::collections::HashMap;
use std::hash::BuildHasher as _;

use kiyome_core::Env;
use tokio::sync::Semaphore;
use unsu_rpc::subscribe::{Named, SubscribeRequest};
use unsu_server::{Permit, chosen};
use unsu_structs::{CheckServiceNode, IndexedCheckServiceNodes, ServiceSpecificRequest};

use super::{
    Account, Arc, Ask, BYTES, Cache, Content, Duration, Entries, Entry, FOLLOWING, Failed, Held,
    Hit, Inner, Instant, Key, Meta, Mutex, OVERHEAD, Places, RawReply, Request, SocketAddr, State,
    Streams, Told, Weak, after_error, decode_request, ever_longer, fresh, key, lock, name, random,
    sleep, sleep_until, wait_time, waiting, watch,
};
use crate::rows::{Rows, Staged, Took};
use crate::stream::{Lost, Reading};

// ruling: M12-Q11, these four. unsu values.
/// How many views there are, and how many of them for services without an instance.
const VIEWS: usize = 2048;
const EMPTY: usize = 256;
/// What the rows of one take in memory.
const VIEW: usize = 32 << 20;
/// How many snapshots are under way.
const SNAPSHOTS: usize = 64;

/// How long a reader waits for the first snapshot (ruling M12-Q10).
const FIRST: Duration = Duration::from_secs(5);
/// How long one whose answer could not say its age waits for a view without contact.
// ruling: M12-Q10
const UNSURE: Duration = Duration::from_secs(10);
/// After so long without a message a snapshot has failed (unsu value).
const SILENT: Duration = Duration::from_secs(30);

/// The pause after a first failure is a random part of this. Those that follow double up to the other
/// two (ruling M12-Q14, `agent.md` §11.4).
const AFTER_FIRST: Duration = Duration::from_secs(1);
const LATER_LEAST: Duration = Duration::from_secs(50);
const LATER_MOST: Duration = Duration::from_secs(120);
/// A stream that lived for so long has worked: a finished snapshot alone does not end the row of its
/// failures (ruling M12-Q21).
const LIVED: Duration = Duration::from_secs(60);
/// After so many failures in a row blocking calls feed the view, and this long after each try and up to
/// half as much again the stream is tried once more.
const FAILURES: u32 = 3;
const STREAM_AGAIN: Duration = Duration::from_secs(120);

/// Of so many services it is known that they had no room (unsu value).
const TOO_LARGE: usize = 1024;

/// The most messages that are taken before readers see them (unsu value).
const TOGETHER: usize = 1000;

/// What a view tells.
#[derive(Clone)]
pub(super) struct Viewed {
    rows: Rows,
    streamed: bool,
}

/// What all views share.
pub(super) struct Views {
    /// `None` if there are none, by the config or at a server.
    streams: Option<Streams>,
    snapshots: Arc<Semaphore>,
    /// Those that blocking calls feed.
    pub(super) by_calls: Account,
    /// The hashes of the keys that had no room, and until when they get no view: each read would fetch the
    /// service for that, and once more for its answer (ruling M12-Q22).
    too_large: Mutex<HashMap<u64, Instant>>,
}

impl Views {
    pub(super) fn new(streams: Option<Streams>) -> Self {
        Self {
            streams,
            snapshots: Arc::new(Semaphore::new(SNAPSHOTS)),
            by_calls: Account::default(),
            too_large: Mutex::default(),
        }
    }
}

/// The instances of a view that fit a request.
pub struct Seen {
    /// In the order of a server.
    pub nodes: Vec<CheckServiceNode>,
    /// About what they take in memory.
    pub size: usize,
    /// For work with them.
    pub permit: Permit,
    /// `X-Consul-Index`.
    pub index: u64,
    /// Whether a stream feeds the view, for `X-Consul-Query-Backend` (rpc.md §9.21).
    pub streamed: bool,
}

/// An answer to a read of the instances of a service.
pub enum Health {
    /// From a view.
    View(Seen),
    /// Of a server, as it came.
    Server(RawReply),
}

/// Why a subscription ended.
enum Why {
    Lost(Lost),
    /// The rows are too large, or there is no room for them.
    NoRoom,
}

impl From<Lost> for Why {
    fn from(lost: Lost) -> Self {
        Self::Lost(lost)
    }
}

/// The key of the view that answers `request` at an agent of the datacenter `dc`; `None` if none can.
// rulings: M12-Q6, Q8
fn view_key(request: &ServiceSpecificRequest, dc: &str) -> Option<Key> {
    let r = request;
    let is_own = r.datacenter.is_empty() || r.datacenter == dc;
    let has_view = is_own
        && r.source.node.is_empty()
        && r.peer_name.is_empty()
        && !(r.connect || r.ingress || r.require_consistent || r.service_name.is_empty());
    let of_all = has_view.then(|| ServiceSpecificRequest {
        service_name: r.service_name.clone(),
        token: r.token.clone(),
        ..ServiceSpecificRequest::default()
    });
    key(Request::HealthServiceNodes(Box::new(of_all?)), dc).ok()
}

impl Content for Viewed {
    fn entries(places: &mut Places, _: bool) -> &mut Entries<Self> {
        &mut places.views
    }

    fn most(_: &Inner, _: bool) -> usize {
        VIEWS
    }

    async fn read(
        entry: &Entry<Self>,
        cache: &Arc<Inner>,
        reply: RawReply,
        asked_at: Instant,
    ) -> Result<State<Self>, Failed> {
        let permit = reply.permit().await;
        let bytes = reply.len();
        let found: IndexedCheckServiceNodes = reply.decode(&permit)?;
        let rows = permit.run(|| Rows::of(found.nodes.unwrap_or_default(), found.index, bytes));
        let meta = Meta {
            index: found.index,
            known_leader: found.known_leader,
            last_contact: found.last_contact,
        };
        if rows.size > VIEW || !entry.has_room(cache, rows.size) {
            cache.has_no_room(&entry.key);
            // unsu text
            return Err("the cache has no room for the service".to_owned().into());
        }
        Ok(State {
            index: rows.index,
            body: Self {
                rows,
                streamed: false,
            },
            asked_at,
            since: meta.since(),
            is_unsure: meta.is_unsure(),
        })
    }

    fn show(entry: &Entry<Self>, state: State<Self>) -> bool {
        let is_empty = state.body.rows.is_empty();
        entry.told.send_modify(|told| {
            told.state = Some(state);
            told.error = None;
            // Also older rows, if there was no room to keep the newer ones beside them.
            told.is_kept = false;
        });
        let Some(cache) = entry.cache.upgrade() else {
            return false;
        };
        let mut places = cache.lock();
        let views = &mut places.views;
        let place = views.all.get_mut(&entry.key);
        let Some(place) = place.filter(|place| place.id == entry.id) else {
            return false;
        };
        let was_empty = std::mem::replace(&mut place.is_empty, is_empty);
        views.empty = views.empty + usize::from(is_empty) - usize::from(was_empty);
        was_empty || views.empty <= EMPTY || views.remove_oldest_empty()
    }

    fn keep(entry: &Entry<Self>) {
        // The room is that of the new ones.
        lock(&entry.held).resize(entry.size() + entry.kept_size(), usize::MAX);
    }

    async fn follow(entry: &mut Entry<Self>) {
        let Some(cache) = entry.cache.upgrade() else {
            return;
        };
        let Ok(Request::HealthServiceNodes(of)) = decode_request(entry.key.0, &entry.key.1) else {
            return;
        };
        let Some(streams) = cache.views.streams.clone() else {
            let by_calls = cache.by_calls();
            drop(cache);
            if by_calls.is_some() {
                entry.follow_by_calls().await;
            }
            return;
        };
        let source = Source {
            streams,
            snapshots: Arc::clone(&cache.views.snapshots),
            request: SubscribeRequest {
                // agent.md §11.1
                topic: 1,
                token: of.token,
                datacenter: cache.config.datacenter.clone(),
                one: Some(Named {
                    key: of.service_name,
                }),
                ..SubscribeRequest::default()
            },
            cache: entry.cache.clone(),
            env: cache.env.clone(),
        };
        drop(cache);
        let mut failures: u32 = 0;
        let mut begun = source.begin(Some(entry)).await;
        loop {
            let why = match begun {
                Ok(begun) => {
                    let since = Instant::now();
                    let why = entry.go_on(begun).await;
                    if since.elapsed() >= LIVED {
                        failures = 0;
                    }
                    why
                }
                Err(why) => why,
            };
            let Why::Lost(lost) = why else {
                return entry.too_large();
            };
            failures = failures.saturating_add(1);
            let why = match lost {
                Lost::Refused => {
                    failures = failures.max(FAILURES);
                    // unsu text
                    "the server has no subscriptions".to_owned()
                }
                Lost::Elsewhere(why) => why,
                Lost::Again(why) => {
                    let refused = Failed::from(why.clone());
                    if refused.denied() {
                        // The readers ask a server, which tells them itself.
                        entry.told.send_modify(|told| told.refuse(refused));
                        return;
                    }
                    why
                }
            };
            // unsu text
            tracing::debug!(
                view = name(&entry.key),
                failures,
                "a subscription ended: {why}"
            );
            entry.told.send_modify(|told| {
                told.break_off(Instant::now());
                if told.state.is_none() {
                    told.error = Some(Failed::lost(why));
                }
            });
            let by_calls = (failures >= FAILURES).then(|| entry.cache.upgrade()?.by_calls());
            begun = if let Some(Some(_place)) = by_calls {
                tokio::select! {
                    () = entry.follow_by_calls() => return,
                    begun = source.begin_later() => Ok(begun),
                }
            } else {
                entry.pause_view(&source.env, failures).await;
                source.begin(Some(entry)).await
            };
        }
    }
}

/// Where a view subscribes.
struct Source {
    streams: Streams,
    snapshots: Arc<Semaphore>,
    request: SubscribeRequest,
    cache: Weak<Inner>,
    env: Env,
}

/// A subscription with its first snapshot.
struct Begun {
    reading: Reading,
    staged: Staged,
    held: Held,
}

impl Source {
    /// Subscribes and takes the snapshot, one of [`SNAPSHOTS`] at a time. If there is no room for it beside
    /// the old rows of `view`, those go.
    async fn begin(&self, view: Option<&Entry<Viewed>>) -> Result<Begun, Why> {
        // It is never closed.
        let _turn = self.snapshots.acquire().await;
        let mut reading = self.streams.subscribe(&self.request).await?;
        let key = self.request.one.as_ref().map_or("", |one| &one.key);
        let mut staged = Staged::new(key, Rows::default());
        let mut held = self.cache.upgrade().ok_or(Why::NoRoom)?.bytes.none();
        loop {
            let event = tokio::time::timeout(SILENT, reading.next()).await;
            // unsu text
            let event = event.map_err(|_| Lost::Again("the snapshot stopped".to_owned()))??;
            let took = staged.take(event);
            let size = staged.size();
            let mut fits = || {
                let cache = self.cache.upgrade();
                cache.is_some_and(|cache| cache.grow(|| held.resize(size, BYTES)))
            };
            if size > VIEW || !(fits() || view.is_some_and(Entry::forget) && fits()) {
                return Err(Why::NoRoom);
            }
            match took {
                Took::Whole => {
                    return Ok(Begun {
                        reading,
                        staged,
                        held,
                    });
                }
                Took::More => {}
                Took::Bad(why) => return Err(Lost::Again(why.to_owned()).into()),
            }
        }
    }

    /// Tries it every two to three minutes, until it works.
    async fn begin_later(&self) -> Begun {
        loop {
            sleep(STREAM_AGAIN + random(&self.env, STREAM_AGAIN / 2)).await;
            if let Ok(begun) = self.begin(None).await {
                return begun;
            }
        }
    }
}

impl Entry<Viewed> {
    /// What an entry takes without rows.
    fn size(&self) -> usize {
        self.key.1.len() + OVERHEAD
    }

    /// The size of the rows that stay beside those of a server without a leader.
    fn kept_size(&self) -> usize {
        let told = self.told.borrow();
        let kept = told.state.as_ref().filter(|_| told.is_kept);
        kept.map_or(0, |state| state.body.rows.size)
    }

    /// Whether there is room for rows of this size, which this entry then has.
    fn has_room(&self, cache: &Inner, size: usize) -> bool {
        let size = size + self.size();
        cache.grow(|| lock(&self.held).resize(size, BYTES))
    }

    /// Drops the rows, so that their room is free: readers wait or ask a server. Whether there were some.
    fn forget(&self) -> bool {
        let is_there = self
            .told
            .send_if_modified(|told| told.state.take().is_some());
        lock(&self.held).resize(self.size(), BYTES);
        is_there
    }

    fn too_large(&self) {
        let Some(cache) = self.cache.upgrade() else {
            return;
        };
        cache.has_no_room(&self.key);
        if let Some(left_out) = cache.full.due() {
            // unsu text
            tracing::warn!(
                answer = name(&self.key),
                left_out,
                "the cache has no room for the instances of a service, so each read of it asks a server"
            );
        }
    }

    /// Takes over a subscription, and tells its rows until it ends.
    async fn go_on(&mut self, begun: Begun) -> Why {
        let Begun {
            mut reading,
            mut staged,
            held,
        } = begun;
        // For a moment nobody has the bytes, so that they do not count twice.
        drop(held);
        let mut out = reading.out_of_contact();
        let mut is_new = true;
        let mut why = None;
        let mut heard = Instant::now();
        reading.tells();
        loop {
            let Some(cache) = self.cache.upgrade() else {
                return Why::NoRoom;
            };
            if !self.fits(&cache, &mut staged) {
                return Why::NoRoom;
            }
            let since = *out.borrow_and_update();
            if is_new && !self.show_rows(&cache, reading.server(), staged.rows().clone(), since) {
                return Why::NoRoom;
            }
            drop(cache);
            if let Some(why) = why {
                if let Some(since) = *out.borrow() {
                    self.told.send_modify(|told| told.break_off(since));
                }
                return why;
            }
            is_new = false;
            let behind = self.behind.unwrap_or_else(Instant::now);
            let mut next = tokio::select! {
                next = reading.next() => next,
                // It had time to catch up.
                () = sleep_until(behind), if self.behind.is_some() => {
                    self.told.send_if_modified(|told| {
                        told.is_kept = false;
                        false
                    });
                    is_new = true;
                    continue;
                }
                Ok(()) = out.changed() => {
                    let since = *out.borrow_and_update();
                    // The server has a leader again: its own rows are right.
                    self.told.send_if_modified(|told| {
                        is_new = since.is_none() && std::mem::take(&mut told.is_kept);
                        !is_new && told.sees(since)
                    });
                    continue;
                }
                // "Forget all", and then nothing.
                () = sleep_until(heard + SILENT), if staged.is_partial() => {
                    self.told.send_modify(|told| told.break_off(heard));
                    // unsu text
                    return Lost::Again("the snapshot stopped".to_owned()).into();
                }
            };
            heard = Instant::now();
            // All that is there, so that a change in several messages is one.
            for taken in 1.. {
                match next.map(|event| staged.take(event)) {
                    Ok(Took::Whole) => {
                        is_new = true;
                        reading.tells();
                    }
                    Ok(Took::More) => {}
                    Ok(Took::Bad(bad)) => why = Some(Lost::Again(bad.to_owned()).into()),
                    Err(lost) => why = Some(lost.into()),
                }
                // Each message counts before the next one is read.
                let Some(cache) = self.cache.upgrade() else {
                    return Why::NoRoom;
                };
                if !self.fits(&cache, &mut staged) {
                    return Why::NoRoom;
                }
                drop(cache);
                // Before the next one is read, which would be lost (ruling M12-Q22).
                if why.is_some() || taken == TOGETHER {
                    break;
                }
                next = tokio::select! {
                    biased;
                    next = reading.next() => next,
                    () = std::future::ready(()) => break,
                };
            }
        }
    }

    /// Whether `staged` is not too large and there is room for it, perhaps without the old rows beside a new
    /// snapshot.
    fn fits(&self, cache: &Inner, staged: &mut Staged) -> bool {
        staged.largest() <= VIEW
            && (self.has_room(cache, staged.size() + self.kept_size())
                || staged.forget() && self.forget() && self.has_room(cache, staged.size()))
    }

    fn show_rows(
        &mut self,
        cache: &Inner,
        server: &str,
        rows: Rows,
        since: Option<Instant>,
    ) -> bool {
        let (index, size) = (rows.index, rows.size);
        let mut state = State {
            body: Viewed {
                rows,
                streamed: true,
            },
            index,
            asked_at: Instant::now(),
            since,
            is_unsure: false,
        };
        let is_taken = self.takes(server, &mut state).is_some();
        if !is_taken && self.has_room(cache, size + self.kept_size()) {
            return true;
        }
        Viewed::show(self, state)
    }

    /// Waits before the next try after the last of `failures` in a row.
    async fn pause_view(&mut self, env: &Env, failures: u32) {
        let Some(doubled) = failures.checked_sub(2) else {
            self.news.seen();
            return sleep(random(env, AFTER_FIRST)).await;
        };
        tokio::select! {
            () = sleep(ever_longer(env, doubled, LATER_LEAST, LATER_MOST)) => {}
            () = self.news.next() => {}
        }
    }
}

impl Inner {
    /// As [`Self::make_room`], for who has no lock.
    fn grow(&self, mut takes: impl FnMut() -> bool) -> bool {
        takes() || Self::make_room(&mut self.lock(), takes)
    }

    /// `key` gets no view for two to three minutes.
    fn has_no_room(&self, key: &Key) {
        let now = Instant::now();
        let until = now + STREAM_AGAIN + random(&self.env, STREAM_AGAIN / 2);
        let mut all = lock(&self.views.too_large);
        all.retain(|_, until| *until > now);
        if all.len() >= TOO_LARGE
            && let Some(first) = all.iter().min_by_key(|(_, until)| **until)
        {
            let first = *first.0;
            all.remove(&first);
        }
        all.insert(self.hasher.hash_one(key), until);
    }

    fn is_too_large(&self, key: &Key) -> bool {
        let all = lock(&self.views.too_large);
        // Most agents have none.
        !all.is_empty()
            && all
                .get(&self.hasher.hash_one(key))
                .is_some_and(|until| *until > Instant::now())
    }

    /// A place for a view among the blocking calls.
    fn by_calls(&self) -> Option<Held> {
        let mut places = self.lock();
        let following = &mut places.following;
        if following.all.len() + self.views.by_calls.used() >= FOLLOWING
            && !following.remove_oldest()
        {
            return None;
        }
        self.views.by_calls.take(1, usize::MAX)
    }

    /// A read of `request` beside its view failed, see [`Self::failed`].
    pub(super) fn view_failed(&self, request: &ServiceSpecificRequest, error: &Failed) {
        let Some(key) = view_key(request, &self.config.datacenter).filter(|_| !error.lost) else {
            return;
        };
        let mut places = self.lock();
        if error.denied() {
            if let Some(place) = places.views.take(&key) {
                drop(places);
                place.told.send_modify(|told| told.refuse(error.clone()));
            }
        } else if let Some(place) = places.views.all.get(&key) {
            place.look.notify_one();
        }
    }
}

impl Cache {
    /// The instances that `request` asks for, for `client`: from the view of their service if that can say
    /// them, else from a server. `aged` says that the reader sees the age of what is there; one who does not
    /// gets nothing that may be old. How `request` itself waits does not count.
    ///
    /// # Errors
    /// The error text of a server, or that of a server for a bad filter.
    pub async fn health(
        &self,
        request: ServiceSpecificRequest,
        ask: Ask,
        aged: bool,
        client: SocketAddr,
    ) -> Result<(Health, Hit), String> {
        let inner = &self.0;
        let key = view_key(&request, &inner.config.datacenter);
        let Some(key) = key.filter(|_| inner.agent.server().is_none()) else {
            let request = Request::HealthServiceNodes(Box::new(request));
            if aged {
                let (reply, hit) = self.read(request, ask, client).await?;
                return Ok((Health::Server(reply), hit));
            }
            let reply = self.past(waiting(request, ask.index, ask.wait), client);
            return Ok((Health::Server(reply.await.map_err(|e| e.text)?), Hit::Miss));
        };
        if !request.filter.is_empty() {
            // A bad one is an error at once, and opens no view.
            chosen(&request, std::iter::empty()).await?;
        }
        let ends = Instant::now() + wait_time(ask.wait, &**inner.env.rng());
        let found = inner.view(&Arc::new(key), ask, aged, ends).await;
        let (state, hit) = match found {
            Found::View(state, hit) => (state, hit),
            Found::Ask { old } => {
                let rest = ends.saturating_duration_since(Instant::now()).as_nanos();
                // 0 would be the default (rpc.md §9.5).
                let rest = i64::try_from(rest).unwrap_or(i64::MAX).max(1);
                let own = Request::HealthServiceNodes(Box::new(request.clone()));
                let error = match self.past(waiting(own, ask.index, rest), client).await {
                    Ok(reply) => return Ok((Health::Server(reply), Hit::Miss)),
                    Err(e) => e,
                };
                // As in `following`: what is there now, if it still is.
                let old = old.and_then(|told| told.upgrade()).filter(|_| error.lost);
                let old = old.and_then(|told| told.borrow().state.clone());
                let old = old.filter(|old| after_error(old.age(), ask.control));
                let old = old.ok_or(error.text)?;
                let hit = Hit::Hit { age: old.age() };
                (old, hit)
            }
        };
        Ok((Health::View(seen(&request, state).await?), hit))
    }

    /// The instances that the view for `request` has, if there is one, it has any that fit, and they are at
    /// most `oldest` old; nobody is asked.
    pub async fn viewed(&self, request: &ServiceSpecificRequest, oldest: Duration) -> Option<Seen> {
        let key = view_key(request, &self.0.config.datacenter)?;
        let told = self.0.find::<Viewed>(&key)?;
        let state = told.borrow().state.clone();
        let state = state.filter(|state| state.age() <= oldest)?;
        let seen = seen(request, state).await.ok()?;
        (!seen.nodes.is_empty()).then_some(seen)
    }

    /// Opens the view that can answer `request` later, if there is room, and does not wait for it (ruling
    /// M12-Q17).
    pub fn watch(&self, request: &ServiceSpecificRequest) {
        if self.0.agent.server().is_none()
            && let Some(key) = view_key(request, &self.0.config.datacenter)
            && !self.0.is_too_large(&key)
        {
            drop(self.0.enter::<Viewed>(&Arc::new(key), true));
        }
    }
}

/// What `request` asks for of `state`.
async fn seen(request: &ServiceSpecificRequest, state: State<Viewed>) -> Result<Seen, String> {
    let State { body, index, .. } = state;
    let (nodes, permit) = chosen(request, body.rows.instances()).await?;
    Ok(Seen {
        size: permit.run(|| body.rows.size_of(&nodes)),
        nodes,
        permit,
        index,
        streamed: body.streamed,
    })
}

/// What a view has for a reader.
enum Found {
    View(State<Viewed>, Hit),
    /// Nothing: a server is asked for the rest of the wait. What is there is `old`, if that may go out
    /// when no server answers.
    Ask {
        old: Option<Weak<watch::Sender<Told<Viewed>>>>,
    },
}

impl Inner {
    /// What the view of `key` says to a reader who waits until `ends`. Nothing of the view is held when a
    /// server is to be asked.
    async fn view(self: &Arc<Self>, key: &Arc<Key>, ask: Ask, aged: bool, ends: Instant) -> Found {
        let none = Found::Ask { old: None };
        if self.is_too_large(key) {
            return none;
        }
        let Some((reader, _)) = self.enter::<Viewed>(key, true) else {
            return none;
        };
        let mut told = reader.told.subscribe();
        let is_first = told.borrow_and_update().state.is_none();
        let is_there = |t: &Told<Viewed>| t.state.is_some() || t.error.is_some() || t.ended;
        // An empty answer is no way out (`agent.md` §11.4).
        let has_first = {
            let first = tokio::time::timeout(FIRST, told.wait_for(is_there));
            first.await.is_ok()
        };
        if !has_first {
            return none;
        }
        let of = |state: &State<Viewed>| {
            let hit = Hit::Hit { age: state.age() };
            Found::View(state.clone(), hit)
        };
        if !is_first
            && let Some(state) = &told.borrow().state
            && !fresh(state.age(), ask.control)
        {
            let old = Some(Arc::downgrade(&reader.told));
            return Found::Ask { old };
        }
        let mut had = 0;
        let (mut has_waited, mut is_new) = (false, ask.index == 0);
        let mut unsure = None;
        loop {
            let until = {
                let told = told.borrow_and_update();
                let is_stopping = self.stopping.is_cancelled();
                let Some(state) = &told.state else {
                    return none;
                };
                // As the wait of a server: the client's index is passed, or what it saw went away.
                is_new |= state.index > ask.index || state.index < had;
                had = state.index;
                let is_sure = aged || state.since.is_none();
                let is_over = is_new || ends <= Instant::now();
                if is_stopping || (is_sure && is_over && (is_first || !told.ended)) {
                    return if (is_first || has_waited) && state.age().is_zero() {
                        Found::View(state.clone(), Hit::Miss)
                    } else {
                        of(state)
                    };
                }
                if told.ended {
                    return none;
                }
                if is_sure {
                    unsure = None;
                    ends
                } else {
                    // Its end is that of the wait too, after which a server says what is right.
                    let from = *unsure.get_or_insert_with(Instant::now);
                    let until = (from + UNSURE).min(ends);
                    if until <= Instant::now() {
                        return none;
                    }
                    until
                }
            };
            has_waited = true;
            tokio::select! {
                biased;
                _ = told.changed() => {}
                () = sleep_until(until) => {}
                () = self.stopping.cancelled() => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use bytes::Bytes;
    use h2::server::SendResponse;
    use kiyome_testkit::{SeededRng, SeqIdGen};
    use serde_json::json;
    use tokio::sync::Notify;
    use tokio::task::JoinSet;
    use unsu_rpc::subscribe::{Event, Payload, ServiceHealth};

    use super::super::{Control, UNUSED};
    use super::*;
    use crate::client::Followed;
    use crate::stream::tests::{S, Servers, answer, config, end, framed, hold, put, refuse};

    const ME: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 9);
    const NOW: Hit = Hit::Hit {
        age: Duration::ZERO,
    };

    fn cache_of(client: crate::Client, hcl: &str) -> Cache {
        let env = Env::new(
            Arc::new(kiyome_core::SystemClock::new()),
            Arc::new(SeededRng::new(7)),
            Arc::new(SeqIdGen::default()),
        );
        Cache::new(client, config(hcl), env)
    }

    fn instance(service: &str, port: i64) -> CheckServiceNode {
        let instance = json!({"Node": {"Node": "n1"},
            "Service": {"ID": service, "Service": service, "Port": port}});
        serde_json::from_value(instance).unwrap()
    }

    /// The message of an instance of `service` with a text of `bytes` bytes.
    fn one(index: u64, service: &str, port: i64, bytes: usize) -> Vec<u8> {
        let mut of = instance(service, port);
        let own = of.service.as_mut().unwrap();
        own.tags = Some(vec!["t".into(), "x".repeat(bytes)]);
        let health = ServiceHealth::present(of.node.as_ref().unwrap(), own, []);
        framed(&Event {
            index,
            payload: Some(Payload::Health(health.into())),
        })
    }

    fn whole(index: u64, service: &str, port: i64) -> Bytes {
        [one(index, service, port, 0), framed(&end(index))]
            .concat()
            .into()
    }

    /// Answers with `bytes`, and then with nothing more.
    fn say(respond: SendResponse<Bytes>, bytes: Bytes) {
        let mut body = answer(respond);
        tokio::spawn(async move {
            if put(&mut body, bytes).await {
                hold(body);
            }
        });
    }

    fn of(name: &str) -> ServiceSpecificRequest {
        ServiceSpecificRequest {
            service_name: name.into(),
            ..ServiceSpecificRequest::default()
        }
    }

    fn index(index: u64, wait: Duration) -> Ask {
        Ask {
            index,
            wait: i64::try_from(wait.as_nanos()).unwrap(),
            ..Ask::default()
        }
    }

    /// Where an answer is from: a stream, a view that calls feed, or a server.
    #[derive(Debug, PartialEq, Eq, Clone, Copy)]
    enum From {
        Stream,
        Calls,
        Server,
    }

    /// The index of an answer and its ports.
    async fn get(
        cache: &Cache,
        request: ServiceSpecificRequest,
        ask: Ask,
        aged: bool,
    ) -> Result<(From, u64, Vec<i64>, Hit), String> {
        let (health, hit) = Box::pin(cache.health(request, ask, aged, ME)).await?;
        let (from, index, nodes) = match health {
            Health::View(seen) if seen.streamed => (From::Stream, seen.index, seen.nodes),
            Health::View(seen) => (From::Calls, seen.index, seen.nodes),
            Health::Server(reply) => {
                let permit = reply.permit().await;
                let found: IndexedCheckServiceNodes = reply.decode(&permit)?;
                let nodes = found.nodes.unwrap_or_default();
                (From::Server, found.index, nodes)
            }
        };
        let ports = nodes.iter().map(|n| n.service.as_ref().unwrap().port);
        Ok((from, index, ports.collect(), hit))
    }

    /// What `Health.ServiceNodes` says: an instance of `service` with this port.
    fn tell(servers: &Servers, service: &str, index: u64, port: i64) {
        let said = IndexedCheckServiceNodes {
            nodes: Some(vec![instance(service, port)]),
            index,
            known_leader: true,
            ..IndexedCheckServiceNodes::default()
        };
        servers.with(|w| w.health.insert(service.to_owned(), said));
    }

    fn subscribed(servers: &Servers) -> usize {
        servers.with(|w| w.calls.len())
    }

    // req: CACHE-002 (ruling M12-Q10, agent.md §11.4)
    #[tokio::test(start_paused = true)]
    async fn no_empty_answer_without_a_server() {
        let servers = Servers::new(|name, respond| match &*name {
            "never" => hold(answer(respond)),
            "half" => say(respond, one(5, &name, 1, 0).into()),
            status => refuse(respond, status),
        });
        let cache = cache_of(servers.client(&["a", "b"]), "");
        for name in ["never", "half", "14", "8", "12", "2"] {
            tell(&servers, name, 9, 80);
            for ask in [index(1, S * 60), Ask::default(), index(9, S * 7)] {
                let start = Instant::now();
                let tagged = ServiceSpecificRequest {
                    health_filter_type: 1,
                    ..of(name)
                };
                servers.with(|w| w.asked.clear());
                let (from, index, ports, hit) = get(&cache, tagged, ask, true).await.unwrap();
                assert_eq!((index, ports), (9, vec![80]), "{name}");
                let waits = if ask.index == 9 { S * 8 } else { FIRST };
                assert!(start.elapsed() <= waits, "{name}: {:?}", start.elapsed());
                // One call of the reader, if any.
                let own = servers.with(|w| {
                    let own = w.asked.iter().filter(|r| r.health_filter_type == 1);
                    own.count()
                });
                assert_eq!(own, usize::from(from == From::Server), "{name}");
                assert!(from != From::Server || hit == Hit::Miss);
                assert_ne!(from, From::Stream);
            }
            // The error of a server, and none of the cache.
            servers.with(|w| w.refuses = Some("no such thing".into()));
            let other = ServiceSpecificRequest {
                token: "t".into(),
                ..of(name)
            };
            let refused = get(&cache, other, Ask::default(), true).await;
            let refused = refused.unwrap_err();
            assert!(refused.ends_with("no such thing"), "{name}: {refused}");
            servers.with(|w| w.refuses = None);
        }
    }

    // req: CACHE-002 (rulings M12-Q14, Q16)
    #[tokio::test(start_paused = true)]
    async fn calls_feed_a_view_until_a_stream_comes() {
        let works = Arc::new(Mutex::new(false));
        let streams = Arc::clone(&works);
        let servers = Servers::new(move |name, respond| {
            if *streams.lock().unwrap() {
                say(respond, whole(20, &name, 82));
            } else {
                refuse(respond, "12");
            }
        });
        tell(&servers, "web", 9, 80);
        let cache = cache_of(servers.client(&["a"]), "");
        let first = get(&cache, of("web"), Ask::default(), true).await;
        // No server has streams, so that calls feed it at once.
        assert_eq!(first, Ok((From::Calls, 9, vec![80], Hit::Miss)));
        sleep(S).await;
        let next = get(&cache, of("WEB"), Ask::default(), true).await;
        assert_eq!(next, Ok((From::Calls, 9, vec![80], NOW)));
        assert_eq!(cache.figures().fed_by_calls, 1);
        // A change wakes who waits, a restore too.
        for (seen, to, port) in [(9, 10, 81), (10, 4, 80)] {
            let (woken, ()) =
                tokio::join!(get(&cache, of("web"), index(seen, S * 60), false), async {
                    sleep(S * 2).await;
                    tell(&servers, "web", to, port);
                });
            let (from, index, ports, _) = woken.unwrap();
            assert_eq!((from, index, ports), (From::Calls, to, vec![port]));
        }
        // The stream is tried every two to three minutes.
        *works.lock().unwrap() = true;
        let tried = subscribed(&servers);
        sleep(S * 180).await;
        assert_eq!(subscribed(&servers), tried + 1);
        let now = get(&cache, of("web"), Ask::default(), true).await;
        assert_eq!(now, Ok((From::Stream, 20, vec![82], NOW)));
        assert_eq!(cache.figures().fed_by_calls, 0);
        assert_eq!(servers.with(|w| w.waiting), 0);

        let without = cache_of(servers.client(&["a"]), "use_streaming_backend = false\n");
        get(&without, of("web"), Ask::default(), true)
            .await
            .unwrap();
        let now = get(&without, of("web"), Ask::default(), true).await;
        assert_eq!(now.unwrap().0, From::Calls);
        assert_eq!(subscribed(&servers), tried + 1);

        // Without a leader the age is the contact at the end of the call, which was out for minutes.
        servers.with(|w| {
            let said = w.health.get_mut("web").unwrap();
            (said.known_leader, said.last_contact) = (false, 200_000_000_000);
        });
        sleep(S).await;
        let age = loop {
            let now = get(&without, of("web"), Ask::default(), true).await;
            match now.unwrap().3 {
                Hit::Hit { age } if !age.is_zero() => break age,
                _ => sleep(S).await,
            }
        };
        assert!((S * 200..=S * 201).contains(&age), "{age:?}");
    }

    // req: CACHE-002, ARC-6 (rulings M12-Q11, Q14)
    #[tokio::test(start_paused = true)]
    async fn full_servers_are_asked_by_calls_as_far_as_these_go() {
        let is_full = Arc::new(Mutex::new(true));
        let full = Arc::clone(&is_full);
        let servers = Servers::new(move |name, respond| {
            if *full.lock().unwrap() {
                refuse(respond, "14");
            } else {
                say(respond, whole(20, &name, 82));
            }
        });
        servers.with(|w| w.leaders.insert("c".into()));
        let cache = cache_of(servers.client(&["a", "b", "c"]), "");
        let names: Vec<_> = (0..300).map(|i| format!("s{i}")).collect();
        for name in &names {
            tell(&servers, name, 9, 80);
            cache.watch(&of(name));
        }
        sleep(S * 5).await;
        let mut from = HashMap::new();
        for name in &names {
            let (of_it, index, ports, _) =
                get(&cache, of(name), Ask::default(), true).await.unwrap();
            assert_eq!((index, ports), (9, vec![80]));
            *from.entry(format!("{of_it:?}")).or_insert(0) += 1;
        }
        assert_eq!(from["Calls"], FOLLOWING);
        assert_eq!(from["Server"], 300 - FOLLOWING);
        let figures = cache.figures();
        assert_eq!((figures.fed_by_calls, figures.views), (FOLLOWING, 300));
        assert_eq!(servers.with(|w| w.waiting), FOLLOWING);
        // All three were asked, on one connection each.
        let opened: HashSet<_> = servers.with(|w| w.opened.iter().cloned().collect());
        assert_eq!(opened.len(), 3);

        *is_full.lock().unwrap() = false;
        sleep(S * 181).await;
        for name in &names {
            let now = get(&cache, of(name), Ask::default(), true).await;
            assert_eq!(now, Ok((From::Stream, 20, vec![82], NOW)));
        }
        let figures = cache.figures();
        assert_eq!((figures.fed_by_calls, figures.calls), (0, 0));
    }

    // req: CACHE-002 (rulings M12-Q10, Q13)
    #[tokio::test(start_paused = true)]
    async fn out_of_contact() {
        let servers = Servers::new(|name, respond| say(respond, whole(9, &name, 80)));
        tell(&servers, "web", 12, 81);
        let cache = cache_of(servers.client(&["a", "b"]), "");
        let first = get(&cache, of("web"), Ask::default(), true).await;
        assert_eq!(first, Ok((From::Stream, 9, vec![80], Hit::Miss)));
        // Whoever waits when the contact goes waits for 10 s more.
        let waits = {
            let cache = cache.clone();
            tokio::spawn(async move {
                let answer = get(&cache, of("web"), index(9, S * 300), false).await;
                (answer, Instant::now())
            })
        };
        sleep(S * 31).await;
        servers.with(|w| w.leaders.clear());
        let start = Instant::now();
        let (answer, at) = waits.await.unwrap();
        assert_eq!(answer, Ok((From::Server, 12, vec![81], Hit::Miss)));
        assert!(
            at - start > S * 30 && at - start <= S * 70,
            "{:?}",
            at - start
        );
        let (from, _, ports, hit) = get(&cache, of("web"), Ask::default(), true).await.unwrap();
        let Hit::Hit { age } = hit else {
            panic!("{hit:?}");
        };
        assert_eq!((from, ports), (From::Stream, vec![80]));
        assert!(age > S * 30 && age < S * 90, "{age:?}");
        // Too old for this one, but better than an error if he says so.
        let control = Control {
            max_age: Some(S),
            stale_if_error: Some(S * 600),
        };
        let ask = Ask {
            control,
            ..Ask::default()
        };
        let asked = get(&cache, of("web"), ask, true).await;
        assert_eq!(asked, Ok((From::Server, 12, vec![81], Hit::Miss)));
        servers.with(|w| w.refuses = Some(unsu_rpc::NO_LEADER.into()));
        let old = get(&cache, of("web"), ask, true).await.unwrap();
        assert!(
            matches!(old, (From::Stream, 9, _, Hit::Hit { .. })),
            "{old:?}"
        );
        let start = Instant::now();
        let refused = get(&cache, of("web"), index(1, S * 60), false).await;
        assert!(refused.unwrap_err().ends_with(unsu_rpc::NO_LEADER));
        assert!(start.elapsed() >= UNSURE);
        // Back again.
        servers.with(|w| {
            w.refuses = None;
            w.leaders.insert("a".into());
        });
        sleep(S * 31).await;
        let now = get(&cache, of("web"), index(1, S), false).await;
        assert_eq!(now, Ok((From::Stream, 9, vec![80], NOW)));
        assert_eq!(subscribed(&servers), 1);
    }

    // req: CACHE-002 (rulings M12-Q14, Q21)
    #[tokio::test(start_paused = true)]
    async fn a_lost_connection_leaves_the_rows() {
        // Its server says nothing more, or it ends.
        for is_silent in [true, false] {
            let servers = Servers::new(|name, respond| say(respond, whole(9, &name, 80)));
            tell(&servers, "web", 9, 80);
            let cache = cache_of(servers.client(&["a"]), "");
            get(&cache, of("web"), Ask::default(), true).await.unwrap();
            sleep(S * 100).await;
            servers.with(|w| {
                if is_silent {
                    w.silent.insert("a".into());
                }
                w.down.insert("a".into());
            });
            if !is_silent {
                sleep(S / 100).await;
                let (.., hit) = get(&cache, of("web"), Ask::default(), true).await.unwrap();
                assert!(matches!(hit, Hit::Hit { age } if age >= S / 200), "{hit:?}");
            }
            sleep(S * 41).await;
            let (.., ports, hit) = get(&cache, of("web"), Ask::default(), true).await.unwrap();
            assert_eq!(ports, [80]);
            let Hit::Hit { age } = hit else {
                panic!("{hit:?}");
            };
            assert!(age >= S * 40, "{age:?}");
            servers.with(|w| {
                w.silent.clear();
                w.down.clear();
            });
            sleep(S * 200).await;
            let now = get(&cache, of("web"), Ask::default(), true).await;
            assert_eq!(now, Ok((From::Stream, 9, vec![80], NOW)));
        }
    }

    // req: CACHE-001, CACHE-002 (rulings M12-Q1, Q13)
    #[tokio::test(start_paused = true)]
    async fn the_age_goes_on_at_another_server_without_a_leader() {
        // The server of the streams says nothing more, or its connection ends, and the other one is cut
        // off from its leader.
        for (is_silent, known) in [(true, S * 41), (false, S)] {
            let servers = Servers::new(|name, respond| say(respond, whole(9, &name, 80)));
            let cache = cache_of(servers.client(&["a", "b"]), "");
            get(&cache, of("web"), Ask::default(), true).await.unwrap();
            sleep(S * 100).await;
            servers.with(|w| {
                if is_silent {
                    w.silent.insert("a".into());
                }
                w.down.insert("a".into());
                w.leaders.clear();
            });
            let lost = Instant::now();
            sleep(known).await;
            while lost.elapsed() < S * 300 {
                let (.., hit) = get(&cache, of("web"), Ask::default(), true).await.unwrap();
                let Hit::Hit { age } = hit else {
                    panic!("{hit:?}");
                };
                assert!(
                    age + S / 10 >= lost.elapsed(),
                    "{age:?} {:?}",
                    lost.elapsed()
                );
                sleep(S).await;
            }
            assert_eq!(servers.with(|w| w.opened.clone()), ["a", "b"]);
            servers.with(|w| w.leaders.insert("b".into()));
            sleep(S * 31).await;
            let now = get(&cache, of("web"), Ask::default(), true).await;
            assert_eq!(now, Ok((From::Stream, 9, vec![80], NOW)));
        }
    }

    /// The ports and the age that a reader of `web` gets.
    async fn seen(cache: &Cache) -> (Vec<i64>, Duration) {
        let (.., ports, hit) = get(cache, of("web"), Ask::default(), true).await.unwrap();
        let age = match hit {
            Hit::Hit { age } => age,
            Hit::Miss => Duration::ZERO,
        };
        (ports, age)
    }

    // req: CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_new_view_knows_since_when_its_server_has_no_leader() {
        for one_leads in [false, true] {
            let servers = Servers::new(|name, respond| say(respond, whole(5, &name, 70)));
            servers.with(|w| {
                let cut = Instant::now() - S * 600;
                w.leaders.clear();
                w.led = ["a", "b"].map(|s| (s.to_owned(), cut)).into();
                if one_leads {
                    w.leaders.insert("b".into());
                }
            });
            let cache = cache_of(servers.client(&["a", "b"]), "");
            let start = Instant::now();
            while start.elapsed() < S * 100 {
                let (ports, age) = seen(&cache).await;
                assert_eq!(ports, [70]);
                let right = if one_leads {
                    age.is_zero()
                } else {
                    age + S / 10 >= S * 600 + start.elapsed()
                };
                assert!(right, "{age:?} after {:?}", start.elapsed());
                sleep(S).await;
            }
            let wants = if one_leads { "b" } else { "a" };
            assert_eq!(servers.with(|w| w.opened.clone()), [wants]);
        }
    }

    // req: CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn older_rows_of_a_server_without_a_leader_replace_none() {
        let is_old = Arc::new(Mutex::new(false));
        let old = Arc::clone(&is_old);
        let servers = Servers::new(move |name, respond| {
            let (index, port) = if *old.lock().unwrap() {
                (5, 70)
            } else {
                (9, 80)
            };
            say(respond, whole(index, &name, port));
        });
        let cache = cache_of(servers.client(&["a", "b"]), "");
        assert_eq!(seen(&cache).await.0, [80]);
        sleep(S * 100).await;
        *is_old.lock().unwrap() = true;
        servers.with(|w| {
            w.leaders.clear();
            w.led.insert("b".into(), Instant::now() - S * 600);
            w.down.insert("a".into());
        });
        let lost = Instant::now();
        while lost.elapsed() < S * 200 {
            sleep(S).await;
            let (ports, age) = seen(&cache).await;
            assert_eq!(ports, [80], "{:?}", lost.elapsed());
            assert!(age + S >= lost.elapsed(), "{age:?} {:?}", lost.elapsed());
            assert!(age <= lost.elapsed() + S, "{age:?} {:?}", lost.elapsed());
        }
        assert_eq!(servers.with(|w| w.opened.clone()), ["a", "b"]);
        // Both are counted, and the older ones are right once their server has a leader.
        let held = cache.figures().bytes;
        servers.with(|w| w.leaders.insert("b".into()));
        sleep(S * 31).await;
        assert_eq!(seen(&cache).await, (vec![70], Duration::ZERO));
        assert!(cache.figures().bytes < held);
    }

    // req: CACHE-002 (ruling M12-Q26)
    #[tokio::test(start_paused = true)]
    async fn rows_that_stay_outside_keep_their_own_time() {
        let servers = Servers::new(|name, respond| say(respond, whole(9, &name, 80)));
        let client = servers.client(&["a", "b"]);
        let cache = cache_of(client.clone(), "");
        let state = |index, since| State {
            body: Viewed {
                rows: Rows::default(),
                streamed: true,
            },
            index,
            asked_at: Instant::now(),
            since,
            is_unsure: false,
        };
        let told = Told {
            state: Some(state(9, Some(Instant::now()))),
            ..Told::default()
        };
        let inner = &cache.0;
        let mut entry = Entry {
            cache: Arc::downgrade(inner),
            servers: client.clone(),
            news: client.news(),
            key: Arc::new(view_key(&of("web"), "dc1").unwrap()),
            id: 1,
            told: Arc::new(watch::Sender::new(told)),
            held: Arc::new(Mutex::new(inner.bytes.none())),
            calls: inner.calls.clone(),
            followed: Followed::new(|_, _| ()),
            fell: inner.fell.subscribe(),
            look: Arc::default(),
            shown_from: "a".into(),
            behind: None,
        };
        // Without room for both they are shown all the same, and then with the contact that their server lost.
        let lost = Some(Instant::now() - S * 70);
        let mut old = state(5, lost);
        assert_eq!(entry.takes("b", &mut old), None);
        assert_eq!((old.since, entry.behind), (lost, None));
        // The 5 s begin once it is sure of a leader.
        assert_eq!(entry.takes("b", &mut state(5, None)), None);
        assert_eq!(entry.behind, Some(Instant::now() + S * 5));
        sleep(S * 5).await;
        assert_eq!(entry.takes("b", &mut state(5, None)), Some(true));
    }

    // req: CACHE-002 (ruling M12-Q26)
    #[tokio::test(start_paused = true)]
    async fn another_server_that_says_less_has_time_to_catch_up() {
        for catches_up in [true, false] {
            let next = Mutex::new(true);
            let servers = Servers::new(move |name, respond| {
                let mut body = answer(respond);
                let mut is_first = next.lock().unwrap();
                let first = std::mem::replace(&mut *is_first, false);
                tokio::spawn(async move {
                    let (index, port) = if first { (9, 80) } else { (5, 70) };
                    put(&mut body, whole(index, &name, port)).await;
                    if !first && catches_up {
                        sleep(S * 2).await;
                        put(&mut body, one(11, &name, 90, 0).into()).await;
                    }
                    hold(body);
                });
            });
            let cache = cache_of(servers.client(&["a", "b"]), "");
            assert_eq!(seen(&cache).await.0, [80]);
            sleep(S * 5).await;
            servers.with(|w| w.down.insert("a".into()));
            let lost = Instant::now();
            let mut new = None;
            while lost.elapsed() < S * 20 {
                let (ports, age) = seen(&cache).await;
                if ports == [80] {
                    assert!(new.is_none() && age + S / 2 >= lost.elapsed(), "{age:?}");
                } else {
                    assert_eq!(
                        (ports, age),
                        (vec![if catches_up { 90 } else { 70 }], Duration::ZERO)
                    );
                    new = new.or(Some(lost.elapsed()));
                }
                sleep(S / 10).await;
            }
            let (new, least) = (new.unwrap(), if catches_up { S * 2 } else { S * 5 });
            assert!(new >= least && new < least + S * 2, "{catches_up} {new:?}");
        }
    }

    // req: CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_connection_that_breaks_forgets_no_bad_look() {
        let servers = Servers::new(|name, respond| say(respond, whole(9, &name, 80)));
        let client = servers.client(&["a", "b"]);
        let cache = cache_of(client.clone(), "");
        seen(&cache).await;
        sleep(S * 91).await;
        // The leader goes, one look sees it, and then the connection breaks.
        servers.with(|w| w.leaders.clear());
        let lost = Instant::now();
        sleep(S * 55).await;
        servers.with(|w| w.down.extend(["a", "b"].map(str::to_owned)));
        sleep(S * 40).await;
        let (_, age) = seen(&cache).await;
        assert!(age + S >= lost.elapsed(), "{age:?} {:?}", lost.elapsed());

        // Gossip finds a silent server before the PING does: nobody knows since when it is.
        let servers = Servers::new(|name, respond| say(respond, whole(9, &name, 80)));
        let client = servers.client(&["a", "b"]);
        let cache = cache_of(client.clone(), "");
        seen(&cache).await;
        sleep(S * 91).await;
        servers.with(|w| w.silent.extend(["a", "b"].map(str::to_owned)));
        let lost = Instant::now();
        sleep(S * 20).await;
        client.known(&["b"]);
        sleep(S / 10).await;
        let (_, age) = seen(&cache).await;
        assert!(age + S >= lost.elapsed(), "{age:?} {:?}", lost.elapsed());
    }

    /// Servers that send 80, and 81 each time that they are told to.
    fn change_by(change: &Arc<Notify>) -> Servers {
        let comes = Arc::clone(change);
        Servers::new(move |name, respond| {
            let comes = Arc::clone(&comes);
            let mut body = answer(respond);
            tokio::spawn(async move {
                put(&mut body, whole(9, &name, 80)).await;
                comes.notified().await;
                let of = instance(&name, 81);
                let own = of.service.as_ref().unwrap();
                let health = ServiceHealth::present(of.node.as_ref().unwrap(), own, []);
                let event = Event {
                    index: 10,
                    payload: Some(Payload::Health(health.into())),
                };
                put(&mut body, framed(&event).into()).await;
                hold(body);
            });
        })
    }

    // req: CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_server_that_is_back_has_its_age_until_it_caught_up() {
        // Wherever the looks fall.
        for after in 0..31 {
            let change = Arc::new(Notify::new());
            let servers = change_by(&change);
            let cache = cache_of(servers.client(&["a"]), "");
            seen(&cache).await;
            servers.with(|w| w.leaders.clear());
            sleep(S * (60 + after)).await;
            // It has heard from the leader, and then knows it, and has what it missed 3 s later.
            servers.with(|w| w.led.insert("a".into(), Instant::now()));
            sleep(S / 2).await;
            servers.with(|w| w.leaders.insert("a".into()));
            for _ in 0..30 {
                let (ports, age) = seen(&cache).await;
                assert_eq!(ports, [80]);
                assert!(age >= S * 60, "{age:?}, {after}");
                sleep(S / 10).await;
            }
            change.notify_one();
            sleep(S * 7).await;
            assert_eq!(seen(&cache).await, (vec![81], Duration::ZERO), "{after}");
        }
    }

    // req: CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_server_that_was_cut_off_too_has_an_age_until_it_caught_up() {
        let change = Arc::new(Notify::new());
        let servers = change_by(&change);
        let cache = cache_of(servers.client(&["a", "b"]), "");
        seen(&cache).await;
        sleep(S * 31).await;
        servers.with(|w| w.silent.extend(["a", "b"].map(str::to_owned)));
        sleep(S * 60).await;
        // The agent comes to b for the first time, which has a leader again, and what it missed 3 s later.
        servers.with(|w| {
            w.silent.remove("b");
        });
        let back = Instant::now();
        while servers.with(|w| !w.opened.contains(&"b".to_owned())) {
            sleep(S / 10).await;
            assert!(back.elapsed() < S * 60);
        }
        for _ in 0..30 {
            let (ports, age) = seen(&cache).await;
            assert_eq!(ports, [80]);
            assert!(age >= S * 60, "{age:?}");
            sleep(S / 10).await;
        }
        // For a and for b.
        change.notify_waiters();
        sleep(S * 7).await;
        assert_eq!(seen(&cache).await, (vec![81], Duration::ZERO));
    }

    // req: CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_few_good_seconds_between_two_failures_count() {
        for falls_silent in [false, true] {
            let change = Arc::new(Notify::new());
            let servers = change_by(&change);
            let cache = cache_of(servers.client(&["a"]), "");
            seen(&cache).await;
            sleep(S * 31).await;
            servers.with(|w| w.leaders.clear());
            sleep(S * 91).await;
            assert!(seen(&cache).await.1 > S * 30);
            // Well for 6 s, in which no regular look falls.
            servers.with(|w| w.leaders.insert("a".into()));
            change.notify_one();
            sleep(S * 6).await;
            let well = Instant::now();
            servers.with(|w| {
                if falls_silent {
                    w.silent.insert("a".into());
                } else {
                    w.leaders.clear();
                }
            });
            sleep(S * 90).await;
            let (ports, age) = seen(&cache).await;
            assert_eq!(ports, [81]);
            let since = well.elapsed();
            assert!(
                age + S >= since && age <= since + S * 6,
                "{age:?} {since:?}"
            );
        }
    }

    // req: CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_new_snapshot_that_stops_ends_the_stream() {
        let begun = Arc::new(Mutex::new(0));
        let count = Arc::clone(&begun);
        let servers = Servers::new(move |name, respond| {
            let first = {
                let mut count = count.lock().unwrap();
                *count += 1;
                *count == 1
            };
            let mut body = answer(respond);
            tokio::spawn(async move {
                put(&mut body, whole(9, &name, 80)).await;
                if first {
                    sleep(S * 100).await;
                    let anew = Event {
                        index: 0,
                        payload: Some(Payload::StartAnew(true)),
                    };
                    put(&mut body, framed(&anew).into()).await;
                    put(&mut body, one(20, &name, 81, 0).into()).await;
                }
                hold(body);
            });
        });
        let cache = cache_of(servers.client(&["a"]), "");
        seen(&cache).await;
        sleep(S * 129).await;
        assert_eq!(seen(&cache).await, (vec![80], Duration::ZERO));
        assert_eq!(*begun.lock().unwrap(), 1);
        sleep(S * 3).await;
        assert_eq!(*begun.lock().unwrap(), 2);
        assert_eq!(seen(&cache).await, (vec![80], Duration::ZERO));
    }

    // req: CACHE-001, CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_server_in_use_is_looked_at_once_in_30_s() {
        // Streams, and calls that feed views: whoever uses it.
        let servers = Servers::new(|name, respond| {
            if name.starts_with('s') {
                say(respond, whole(9, &name, 80));
            } else {
                refuse(respond, "12");
            }
        });
        let cache = cache_of(servers.client(&["a", "b"]), "");
        for i in 0..50 {
            for name in [format!("s{i}"), format!("c{i}")] {
                tell(&servers, &name, 9, 80);
                cache.watch(&of(&name));
            }
        }
        sleep(S * 600).await;
        let looks = servers.with(|w| w.looks.clone());
        assert!(looks["a"] <= 22, "{looks:?}");
        assert_eq!(looks.get("b"), None);
        // Not more often without a leader, but for the second look.
        servers.with(|w| {
            w.looks.clear();
            w.leaders.clear();
            w.health
                .values_mut()
                .for_each(|said| said.known_leader = false);
        });
        sleep(S * 600).await;
        let looks = servers.with(|w| w.looks.clone());
        assert!(looks.values().all(|n| (19..=23).contains(n)), "{looks:?}");
        assert_eq!(looks.len(), 2);
        // Nobody uses it any more.
        drop(cache);
        sleep(S * 400).await;
        let before = servers.with(|w| w.looks["a"]);
        sleep(S * 400).await;
        assert_eq!(servers.with(|w| w.looks["a"]), before);
    }

    // req: CACHE-002 (ruling M12-Q18)
    #[tokio::test(start_paused = true)]
    async fn who_may_not_read_gets_nothing() {
        let denied = Arc::new(Mutex::new(false));
        let is_so = Arc::clone(&denied);
        let servers = Servers::new(move |name, respond| {
            if *is_so.lock().unwrap() {
                refuse(respond, "7");
            } else {
                say(respond, whole(9, &name, 80));
            }
        });
        tell(&servers, "web", 9, 80);
        let cache = cache_of(servers.client(&["a"]), "");
        let with = |token: &str| ServiceSpecificRequest {
            token: token.into(),
            ..of("web")
        };
        for token in ["t1", "t2"] {
            let first = get(&cache, with(token), Ask::default(), true).await;
            assert_eq!(first, Ok((From::Stream, 9, vec![80], Hit::Miss)));
        }
        assert_eq!(subscribed(&servers), 2);
        *denied.lock().unwrap() = true;
        servers.with(|w| w.refuses = Some("Permission denied: token".into()));
        // A read beside the view, which only one of them ends, and wakes who waits there.
        let waits = {
            let cache = cache.clone();
            tokio::spawn(async move { get(&cache, with("t1"), index(9, S * 60), true).await })
        };
        sleep(S).await;
        let consistent = ServiceSpecificRequest {
            require_consistent: true,
            token: "t1".into(),
            ..of("web")
        };
        let refused = get(&cache, consistent, Ask::default(), false).await;
        assert!(refused.unwrap_err().contains("Permission denied"));
        let waited = waits.await.unwrap();
        assert!(waited.unwrap_err().contains("Permission denied"));
        assert_eq!(cache.figures().views, 1);
    }

    // req: CACHE-002, ARC-6 (ruling M12-Q11)
    #[tokio::test(start_paused = true)]
    async fn a_flood_moves_nobody_out() {
        let servers = Servers::new(|name, respond| {
            if name.starts_with('s') {
                say(respond, whole(9, &name, 80));
            } else {
                say(respond, framed(&end(9)).into());
            }
        });
        let cache = cache_of(servers.client(&["a"]), "");
        let used: Vec<_> = (0..100).map(|i| format!("s{i}")).collect();
        for name in &used {
            get(&cache, of(name), Ask::default(), true).await.unwrap();
        }
        let use_all = async || {
            for name in &used {
                let now = get(&cache, of(name), Ask::default(), true).await;
                assert_eq!(now, Ok((From::Stream, 9, vec![80], NOW)));
            }
        };
        for (flood, most) in [("none", 100 + EMPTY), ("some", VIEWS)] {
            for i in 0..3000 {
                if i % 1000 == 0 {
                    use_all().await;
                    sleep(S * 25).await;
                }
                let (_, index, ports, _) =
                    get(&cache, of(&format!("{flood}{i}")), Ask::default(), true)
                        .await
                        .unwrap();
                let is_there = flood == "some";
                // Without a view it is the fake server that knows nobody.
                assert!(index == 9 && ports.len() == usize::from(is_there) || index == 1);
            }
            let figures = cache.figures();
            assert!(figures.views <= most, "{flood}: {figures:?}");
            assert!(figures.views > most / 2, "{flood}: {figures:?}");
            use_all().await;
        }
        // What nobody reads ends, and with it its stream.
        sleep(UNUSED + S * 61).await;
        let figures = cache.figures();
        assert_eq!((figures.views, figures.bytes), (0, 0));
        assert_eq!(servers.with(|w| w.closed.len()), 1);
    }

    // req: CACHE-002 (ruling M12-Q11)
    #[tokio::test(start_paused = true)]
    async fn an_empty_view_ends_soon() {
        let servers = Servers::new(|name, respond| match &*name {
            "none" => say(respond, framed(&end(9)).into()),
            _ => say(respond, whole(9, &name, 80)),
        });
        let cache = cache_of(servers.client(&["a"]), "");
        for name in ["none", "web"] {
            let (from, ..) = get(&cache, of(name), Ask::default(), true).await.unwrap();
            assert_eq!(from, From::Stream);
        }
        sleep(S * 121).await;
        assert_eq!(cache.figures().views, 1);
        let (.., hit) = get(&cache, of("web"), Ask::default(), true).await.unwrap();
        assert_eq!(hit, NOW);
    }

    // req: CACHE-002 (ruling M12-Q22)
    #[tokio::test(start_paused = true)]
    async fn a_burst_loses_nothing() {
        let burst = Arc::new(Notify::new());
        let begins = Arc::clone(&burst);
        let mut servers = Servers::new(move |name, respond| {
            let begins = Arc::clone(&begins);
            let mut body = answer(respond);
            tokio::spawn(async move {
                put(&mut body, whole(9, &name, 80)).await;
                begins.notified().await;
                let mut all = Vec::new();
                if name == "anew" {
                    all.extend(framed(&Event {
                        index: 10,
                        payload: Some(Payload::StartAnew(true)),
                    }));
                }
                for i in 0..TOGETHER + 500 {
                    let mut of = instance(&name, 81);
                    let own = of.service.as_mut().unwrap();
                    own.id = format!("i{i}");
                    let health = ServiceHealth::present(of.node.as_ref().unwrap(), own, []);
                    all.extend(framed(&Event {
                        index: 10,
                        payload: Some(Payload::Health(health.into())),
                    }));
                }
                if name == "anew" {
                    all.extend(framed(&end(10)));
                }
                put(&mut body, all.into()).await;
                hold(body);
            });
        });
        servers.pipe = 4 << 20;
        let cache = cache_of(servers.client(&["a"]), "");
        for (name, old) in [("web", 1), ("anew", 0)] {
            get(&cache, of(name), Ask::default(), true).await.unwrap();
            burst.notify_one();
            sleep(S).await;
            let now = get(&cache, of(name), Ask::default(), true).await;
            let (from, index, ports, hit) = now.unwrap();
            assert_eq!((from, index, hit), (From::Stream, 10, NOW), "{name}");
            assert_eq!(ports.len(), TOGETHER + 500 + old, "{name}");
        }
        assert_eq!(subscribed(&servers), 2);
    }

    // req: CACHE-002, ARC-6 (ruling M12-Q22)
    #[tokio::test(start_paused = true)]
    async fn a_service_too_large_is_not_fetched_for_each_read() {
        for by_calls in [false, true] {
            let servers = Servers::new(|name, respond| {
                let mut body = answer(respond);
                tokio::spawn(async move {
                    for i in 0..5 {
                        // Each message is below the bound, and all together are not.
                        let mut of = instance(&name, 80);
                        let own = of.service.as_mut().unwrap();
                        own.id = format!("i{i}");
                        own.tags = Some(vec!["x".repeat(7 << 20)]);
                        let health = ServiceHealth::present(of.node.as_ref().unwrap(), own, []);
                        let event = framed(&Event {
                            index: 9,
                            payload: Some(Payload::Health(health.into())),
                        });
                        for part in event.chunks(100_000) {
                            if !put(&mut body, Bytes::copy_from_slice(part)).await {
                                return;
                            }
                        }
                    }
                    hold(body);
                });
            });
            tell(&servers, "web", 9, 80);
            if by_calls {
                let text = "x".repeat(VIEW);
                servers.with(|w| {
                    let nodes = w.health.get_mut("web").unwrap().nodes.as_mut().unwrap();
                    nodes[0].service.as_mut().unwrap().tags = Some(vec![text]);
                });
            }
            let hcl = if by_calls {
                "use_streaming_backend = false"
            } else {
                ""
            };
            let cache = cache_of(servers.client(&["a"]), hcl);
            let reads = async || {
                for _ in 0..10 {
                    let now = get(&cache, of("web"), Ask::default(), true).await;
                    assert_eq!(now, Ok((From::Server, 9, vec![80], Hit::Miss)));
                    cache.watch(&of("WEB"));
                    sleep(S).await;
                }
                (subscribed(&servers), servers.with(|w| w.asked.len()))
            };
            // Once for the view, and once for each read.
            let first = if by_calls { (0, 11) } else { (1, 10) };
            assert_eq!(reads().await, first);
            // Later it is tried again.
            sleep(S * 180).await;
            let second = if by_calls { (0, 22) } else { (2, 20) };
            assert_eq!(reads().await, second);
        }
    }

    // req: ARC-6 (ruling M12-Q22)
    #[tokio::test(start_paused = true)]
    async fn the_memory_of_large_services_has_a_bound() {
        let servers = Servers::new(|_, respond| refuse(respond, "12"));
        let cache = cache_of(servers.client(&["a"]), "");
        for i in 0..3 * TOO_LARGE {
            let key = view_key(&of(&format!("s{i}")), "dc1").unwrap();
            cache.0.has_no_room(&key);
            assert!(cache.0.is_too_large(&key));
        }
        assert_eq!(lock(&cache.0.views.too_large).len(), TOO_LARGE);
        sleep(S * 181).await;
        let key = view_key(&of("s"), "dc1").unwrap();
        cache.0.has_no_room(&key);
        assert_eq!(lock(&cache.0.views.too_large).len(), 1);
    }

    // req: CACHE-002, ARC-6 (rulings M12-Q11, Q21)
    #[tokio::test(start_paused = true)]
    async fn a_view_too_large_ends() {
        let grow = Arc::new(Notify::new());
        let grows = Arc::clone(&grow);
        let servers = Servers::new(move |name, respond| {
            let grows = Arc::clone(&grows);
            let mut body = answer(respond);
            tokio::spawn(async move {
                put(&mut body, whole(9, &name, 80)).await;
                grows.notified().await;
                if name == "again" {
                    // A new snapshot beside the old rows.
                    let anew = Event {
                        index: 9,
                        payload: Some(Payload::StartAnew(true)),
                    };
                    put(&mut body, framed(&anew).into()).await;
                }
                for i in 0..40 {
                    // Each is another instance.
                    let mut of = instance(&name, 80);
                    let own = of.service.as_mut().unwrap();
                    own.id = format!("i{i}");
                    own.tags = Some(vec!["x".repeat(1 << 20)]);
                    let health = ServiceHealth::present(of.node.as_ref().unwrap(), own, []);
                    let event = Event {
                        index: 10,
                        payload: Some(Payload::Health(health.into())),
                    };
                    for part in framed(&event).chunks(100_000) {
                        if !put(&mut body, Bytes::copy_from_slice(part)).await {
                            return;
                        }
                    }
                }
                hold(body);
            });
        });
        let cache = cache_of(servers.client(&["a"]), "");
        for name in ["web", "again"] {
            tell(&servers, name, 11, 81);
            get(&cache, of(name), Ask::default(), true).await.unwrap();
            let waits = {
                let cache = cache.clone();
                tokio::spawn(async move { get(&cache, of(name), index(10, S * 60), true).await })
            };
            sleep(S).await;
            grow.notify_one();
            let (from, index, ..) = waits.await.unwrap().unwrap();
            // The instances of the first one were seen as they came.
            assert!(index == 11 && from == From::Server, "{name}: {index}");
            sleep(S).await;
            let figures = cache.figures();
            assert_eq!((figures.views, figures.bytes), (0, 0), "{name}");
        }
    }

    // req: CACHE-002, ARC-6 (ruling M12-Q11)
    #[tokio::test(start_paused = true)]
    async fn a_new_snapshot_takes_the_room_of_the_old_rows() {
        let anew = Arc::new(Notify::new());
        let begins = Arc::clone(&anew);
        let servers = Servers::new(move |name, respond| {
            let begins = Arc::clone(&begins);
            let mut body = answer(respond);
            tokio::spawn(async move {
                let large = |index, port| [one(index, &name, port, 1 << 20), framed(&end(index))];
                for part in large(9, 80).concat().chunks(100_000) {
                    put(&mut body, Bytes::copy_from_slice(part)).await;
                }
                begins.notified().await;
                let forget = framed(&Event {
                    index: 10,
                    payload: Some(Payload::StartAnew(true)),
                });
                for part in [forget, large(10, 81).concat()].concat().chunks(100_000) {
                    put(&mut body, Bytes::copy_from_slice(part)).await;
                }
                hold(body);
            });
        });
        let cache = cache_of(servers.client(&["a"]), "");
        let first = get(&cache, of("web"), Ask::default(), true).await;
        assert_eq!(first, Ok((From::Stream, 9, vec![80], Hit::Miss)));
        // Room for half of another one.
        let bytes = &cache.0.bytes;
        let others = bytes.take(BYTES - bytes.used() - (1 << 19), BYTES);
        assert!(others.is_some());
        anew.notify_one();
        sleep(S).await;
        let now = get(&cache, of("web"), Ask::default(), true).await;
        assert_eq!(now, Ok((From::Stream, 10, vec![81], NOW)));
        assert_eq!(subscribed(&servers), 1);
    }

    // req: CACHE-002 (ruling M12-Q21)
    #[tokio::test(start_paused = true)]
    async fn a_stream_that_fails_after_each_snapshot_is_tried_ever_less() {
        // A message with 70,000 checks of nothing: {10: {2: {3: {}, 3: {}, …}}}.
        let checks = [3 << 3 | 2, 0].repeat(70_000);
        let long = |tag: u8, body: &[u8]| {
            let n = u32::try_from(body.len()).unwrap();
            let seven = |shift: u32| u8::try_from(n >> shift & 0x7f).unwrap();
            let length = [seven(0) | 0x80, seven(7) | 0x80, seven(14)];
            [&[tag << 3 | 2][..], &length, body].concat()
        };
        let message = long(10, &long(2, &checks));
        let length = u32::try_from(message.len()).unwrap().to_be_bytes();
        let bad = [&[0][..], &length, &message].concat();
        let servers = Servers::new(move |name, respond| {
            say(respond, [&whole(9, &name, 80)[..], &bad].concat().into());
        });
        tell(&servers, "web", 9, 80);
        let cache = cache_of(servers.client(&["a"]), "");
        let start = Instant::now();
        while start.elapsed() < S * 600 {
            let (_, index, ports, _) = get(&cache, of("web"), Ask::default(), true).await.unwrap();
            assert_eq!((index, ports), (9, vec![80]));
            sleep(S).await;
        }
        let tries = subscribed(&servers);
        assert!((5..=8).contains(&tries), "{tries}");
        assert_eq!(cache.figures().fed_by_calls, 1);
    }

    // req: CACHE-002, ARC-6 (ruling M12-Q21)
    #[tokio::test(start_paused = true)]
    async fn a_server_has_at_most_four_connections_of_an_agent() {
        // Calls and streams at one server, streams at another one than calls, and calls that move.
        for (refuses, moves) in [(false, false), (true, false), (false, true), (true, true)] {
            let is_full = Arc::new(Mutex::new(refuses));
            let full = Arc::clone(&is_full);
            let servers = Servers::new(move |name, respond| {
                // The first one is full, and what comes later goes to another server.
                if std::mem::take(&mut *full.lock().unwrap()) {
                    refuse(respond, "14");
                } else {
                    say(respond, whole(9, &name, 80));
                }
            });
            for name in ["web", "db"] {
                tell(&servers, name, 9, 80);
            }
            let client = servers.client(&["a", "b", "c"]);
            let cache = cache_of(client.clone(), "");
            let redraw = async {
                if moves {
                    client.redraw_often(&cache.0.env).await;
                }
                std::future::pending::<()>().await;
            };
            let plain = async || {
                loop {
                    let request = Request::HealthServiceNodes(Box::new(of("db")));
                    cache.past(request, ME).await.unwrap();
                    sleep(S * 7).await;
                }
            };
            // Of programs, with the default of their wait, one after the other.
            let blocks = async |from: Duration| {
                sleep(from).await;
                loop {
                    let request = Request::HealthServiceNodes(Box::new(of("db")));
                    cache.past(waiting(request, 9, 0), ME).await.unwrap();
                }
            };
            let views = async || {
                let near = ServiceSpecificRequest {
                    source: unsu_structs::QuerySource {
                        node: "n1".into(),
                        ..Default::default()
                    },
                    ..of("db")
                };
                loop {
                    get(&cache, of("web"), Ask::default(), true).await.unwrap();
                    get(&cache, near.clone(), Ask::default(), true)
                        .await
                        .unwrap();
                    let counts = servers.with(|w| w.open.clone());
                    let most = counts.values().map(|(now, _)| *now).max();
                    assert!(most <= Some(4), "{refuses} {moves}: {counts:?}");
                    sleep(S).await;
                }
            };
            let all = async {
                tokio::join!(
                    redraw,
                    plain(),
                    blocks(S),
                    blocks(S * 100),
                    blocks(S * 200),
                    views()
                )
            };
            let hours = if moves { 6 } else { 1 };
            assert!(
                tokio::time::timeout(S * 3600 * hours, Box::pin(all))
                    .await
                    .is_err()
            );
            let counts = servers.with(|w| w.open.clone());
            assert!(counts.values().all(|(_, most)| *most <= 4), "{counts:?}");
        }
    }

    // req: BQ-1, ARC-6
    #[tokio::test(start_paused = true)]
    async fn calls_of_a_broken_connection_go_on_over_one() {
        let servers = Servers::new(|_, respond| refuse(respond, "14"));
        tell(&servers, "db", 9, 80);
        let cache = cache_of(servers.client(&["a"]), "");
        for _ in 0..200 {
            let cache = cache.clone();
            tokio::spawn(async move {
                let request = Request::HealthServiceNodes(Box::new(of("db")));
                cache.past(waiting(request, 9, 0), ME).await
            });
        }
        sleep(S * 5).await;
        servers.with(|w| w.cuts += 1);
        sleep(S * 5).await;
        // Each has asked again.
        let now = servers.with(|w| (w.asked.len(), w.waiting));
        assert_eq!(now, (400, 200));
        let open = servers.with(|w| w.open["a"].0);
        assert!(open <= 4, "{open}");
    }

    // req: CACHE-002, ARC-6 (rulings M12-Q11, Q14)
    #[tokio::test(start_paused = true)]
    async fn all_streams_come_back_in_order() {
        let under_way = Arc::new(Mutex::new((0, 0)));
        let count = Arc::clone(&under_way);
        let servers = Servers::new(move |name, respond| {
            let count = Arc::clone(&count);
            let mut body = answer(respond);
            tokio::spawn(async move {
                {
                    let mut count = count.lock().unwrap();
                    count.0 += 1;
                    count.1 = count.0.max(count.1);
                }
                sleep(S / 20).await;
                put(&mut body, whole(9, &name, 80)).await;
                count.lock().unwrap().0 -= 1;
                hold(body);
            });
        });
        let cache = cache_of(servers.client(&["a", "b"]), "");
        let names: Vec<_> = (0..2000).map(|i| format!("s{i}")).collect();
        for name in &names {
            cache.watch(&of(name));
        }
        sleep(S * 10).await;
        assert_eq!(subscribed(&servers), 2000);
        servers.with(|w| w.down.insert("a".into()));
        sleep(S * 10).await;
        assert_eq!(subscribed(&servers), 4000);
        assert!(under_way.lock().unwrap().1 <= SNAPSHOTS);
        let mut all = JoinSet::new();
        for name in names {
            let cache = cache.clone();
            all.spawn(async move { get(&cache, of(&name), Ask::default(), true).await });
        }
        while let Some(now) = all.join_next().await {
            assert_eq!(now.unwrap(), Ok((From::Stream, 9, vec![80], NOW)));
        }
    }
}
