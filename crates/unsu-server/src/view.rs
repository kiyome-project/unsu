//! Views (STS-5; rulings M10-Q2, Q3, Q5, Q6, Q10, Q11, Q14): what the subscribers of a service are
//! told, made once for all of them.
//!
//! A view looks at the state when its service changes, compares it with what it had, and publishes
//! the latest [`Version`]. There is no queue: a stream sends the way from the version it sent last to
//! the latest, however many were between. The apply of Raft knows nothing of views.

use std::collections::{HashMap, VecDeque};
use std::iter::Peekable;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use bytes::Bytes;
use kiyome_state::WatchSet;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use unsu_rpc::subscribe::{Payload, ServiceHealth, batch};
use unsu_state::{Reader, Snapshot, Table, TableIndexFor as _, fold, node_key};
use unsu_structs::HealthCheck;

use crate::endpoints::{
    INSTANCES_MAX, Instance, LONG_RUN, many, many_checked, pause, watch_service, with_checks,
};
use crate::offload::offload;
use crate::raft::logged;
use crate::rare::Rare;

/// The bytes of all views with their rows, and those that only slow streams still hold (unsu values).
// rulings: M10-Q11, Q20
const NOW_MAX: usize = 192 << 20;
const OLD_MAX: usize = 64 << 20;

/// What helps when a service cannot be sent: an agent filters what it gets itself (unsu text).
const WAY_OUT: &str = "register fewer instances, or with less metadata and shorter check outputs";

/// What a view and a row count beside their texts (unsu values): so views of services that do not
/// exist are bounded too.
const VIEW: usize = 4 << 10;
const ROW: usize = 256;
/// The same for a version.
const VERSION: usize = 256;

/// The most bytes of a message, but for one with a single row (unsu value).
// ruling: M10-Q10
const PART_MAX: usize = 1 << 20;

/// The longest message that an agent takes (`agent.md` §11.4).
// ruling: M10-Q10
const MESSAGE_MAX: usize = 8 << 20;

/// More than a message, or an event of a batch, has beside its payload; and more than the payload of
/// an instance that went is longer than that of the same one before.
const AROUND: usize = 24;

/// The bytes that all views may hold together, in two shares, and those they do.
///
/// What a view has now can be refused, and then the view ends. What only slow streams hold cannot, as
/// it is there already: when its share is full, the streams with the oldest versions end, so that who
/// does not read pays, and nobody else.
// ruling: M10-Q20
struct Budget {
    now: AtomicUsize,
    now_max: usize,
    old: AtomicUsize,
    old_max: usize,
    /// What goes when the streams that were told to have ended.
    going: AtomicUsize,
    /// The versions that a newer one replaced, the oldest first.
    versions: Mutex<VecDeque<Weak<Version>>>,
}

impl Budget {
    fn new(now_max: usize, old_max: usize) -> Self {
        Self {
            now: AtomicUsize::new(0),
            now_max,
            old: AtomicUsize::new(0),
            old_max,
            going: AtomicUsize::new(0),
            versions: Mutex::default(),
        }
    }

    /// Ends the streams with the oldest versions until what is old has room; whether it then has.
    fn make_room(&self) -> bool {
        let mut versions = self.versions.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let going = self.going.load(Ordering::Relaxed);
            if self.old.load(Ordering::Relaxed) <= self.old_max + going {
                return true;
            }
            let Some(oldest) = versions.pop_front() else {
                return false;
            };
            if let Some(oldest) = oldest.upgrade() {
                oldest.keeps.goes();
                oldest.too_old.cancel();
            }
        }
    }

    /// `last` was replaced by a version with the rows `now`: what it has beside them is old from now
    /// on. `olds` are the versions of its view that streams had when they were replaced.
    fn replaced(&self, last: Arc<Version>, now: &[Arc<Row>], olds: &mut Vec<Weak<Version>>) {
        // One is that of the view itself. Nobody gets another any more.
        let read = Arc::strong_count(&last) > 1;
        let (mut all, mut kept) = (0, 0);
        let mut make_old = |held: &Held, more: usize, read: bool| {
            // Not the concern of others while `last` is here, as most of it goes with that.
            let bytes = held.bytes.load(Ordering::Relaxed) + more;
            self.going.fetch_add(bytes, Ordering::Relaxed);
            held.make_old(more);
            all += bytes;
            kept += if read { bytes } else { 0 };
        };
        make_old(&last.held, 0, read);
        let mut now = now.iter().peekable();
        for row in &last.rows {
            while now.next_if(|now| now.key < row.key).is_some() {}
            if now.next_if(|now| Arc::ptr_eq(now, row)).is_none() {
                // An older version may have it too.
                let read = read || Arc::strong_count(row) > 1;
                make_old(&row.held, if read { row.records() } else { 0 }, read);
            }
        }
        if read {
            olds.retain(|version| version.strong_count() > 0);
            olds.push(Arc::downgrade(&last));
            let mut versions = self.versions.lock().unwrap_or_else(PoisonError::into_inner);
            if versions.len() == versions.capacity() {
                versions.retain(|version| version.strong_count() > 0);
            }
            versions.push_back(Arc::downgrade(&last));
        }
        // A row is in all versions of its time, so the newest that is left has it.
        if kept > 0
            && let Some(newest) = olds.iter().rev().find_map(Weak::upgrade)
        {
            newest.keeps.add(kept);
        }
        drop(last);
        self.going.fetch_sub(all, Ordering::Relaxed);
        self.make_room();
    }
}

/// Bytes of a [`Budget`], given back when this is dropped.
struct Held {
    budget: Arc<Budget>,
    bytes: AtomicUsize,
    old: AtomicBool,
}

impl Held {
    /// Bytes that a view has now.
    fn now(budget: &Arc<Budget>, bytes: usize) -> Result<Arc<Self>, End> {
        let held = Self {
            budget: Arc::clone(budget),
            bytes: AtomicUsize::new(0),
            old: AtomicBool::new(false),
        };
        held.grow(bytes)?;
        Ok(Arc::new(held))
    }

    fn grow(&self, bytes: usize) -> Result<(), End> {
        let Budget { now, now_max, .. } = &*self.budget;
        let more = |held: usize| held.checked_add(bytes).filter(|all| all <= now_max);
        let done = now.try_update(Ordering::Relaxed, Ordering::Relaxed, more);
        done.map_err(|_| End::Full)?;
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    /// Bytes that one slow stream alone has.
    fn old(budget: &Arc<Budget>, bytes: usize) -> Arc<Self> {
        budget.old.fetch_add(bytes, Ordering::Relaxed);
        Arc::new(Self {
            budget: Arc::clone(budget),
            bytes: AtomicUsize::new(bytes),
            old: AtomicBool::new(true),
        })
    }

    /// Only slow streams have these from now on, and `more` that others had too.
    fn make_old(&self, more: usize) {
        let Budget { now, old, .. } = &*self.budget;
        let before = self.bytes.fetch_add(more, Ordering::Relaxed);
        self.old.store(true, Ordering::Relaxed);
        old.fetch_add(before + more, Ordering::Relaxed);
        now.fetch_sub(before, Ordering::Relaxed);
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let Budget { now, old, .. } = &*self.budget;
        let of = if *self.old.get_mut() { old } else { now };
        of.fetch_sub(*self.bytes.get_mut(), Ordering::Relaxed);
    }
}

/// What goes with a version when the streams that still have it end.
struct Keeps {
    budget: Arc<Budget>,
    /// How much, and whether the streams were told to end: then [`Budget::going`] has it too.
    bytes: Mutex<(usize, bool)>,
}

impl Keeps {
    fn lock(&self) -> MutexGuard<'_, (usize, bool)> {
        self.bytes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(&self, more: usize) {
        let mut bytes = self.lock();
        bytes.0 += more;
        if bytes.1 {
            self.budget.going.fetch_add(more, Ordering::Relaxed);
        }
    }

    fn remove(&self, less: usize) {
        let mut bytes = self.lock();
        bytes.0 -= less;
        if bytes.1 {
            self.budget.going.fetch_sub(less, Ordering::Relaxed);
        }
    }

    /// The streams were told to end. Called once.
    fn goes(&self) {
        let mut bytes = self.lock();
        bytes.1 = true;
        self.budget.going.fetch_add(bytes.0, Ordering::Relaxed);
    }
}

impl Drop for Keeps {
    fn drop(&mut self) {
        let left = self.lock().0;
        self.remove(left);
    }
}

/// Bytes that a [`Budget`] counts for as long as anybody has a part of them, as HTTP/2 does of what
/// waits for a client.
struct Counted(
    Bytes,
    #[expect(dead_code, reason = "kept for its drop")] Arc<Held>,
);

impl AsRef<[u8]> for Counted {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

fn counted(bytes: Bytes, held: &Arc<Held>) -> Bytes {
    Bytes::from_owner(Counted(bytes, Arc::clone(held)))
}

/// An instance as it is sent.
struct Row {
    /// The keys of its node and of the service's ID: the order of the rows.
    key: (String, String),
    instance: Instance,
    /// The encoded payload.
    body: Bytes,
    held: Arc<Held>,
}

impl Row {
    /// About the bytes of its records, which the store has too until it replaces them.
    fn records(&self) -> usize {
        let Instance { node, service, .. } = &self.instance;
        let checks = self.instance.checks().len() * size_of::<HealthCheck>();
        size_of_val(&**node) + size_of_val(&**service) + checks + self.body.len()
    }
}

/// A message: its index and its encoded payload.
pub(crate) type Message = (u64, Bytes);

/// What a view knows at one time.
pub(crate) struct Version {
    /// 1 for the first.
    number: u64,
    /// Rises with each version.
    pub(crate) index: u64,
    restored_at: u64,
    rows: Vec<Arc<Row>>,
    /// The way from the version before.
    step: Vec<Message>,
    /// Those of the lists and of the step.
    held: Arc<Held>,
    /// Cancelled when the streams that have this have to end (ruling M10-Q20).
    pub(crate) too_old: CancellationToken,
    /// Dropped after all the others.
    keeps: Keeps,
}

impl Version {
    /// That before the first look.
    fn none(budget: &Arc<Budget>) -> Self {
        Self::new(0, 0, 0, Vec::new(), Vec::new(), Held::old(budget, 0))
    }

    fn new(
        number: u64,
        index: u64,
        restored_at: u64,
        rows: Vec<Arc<Row>>,
        step: Vec<Message>,
        held: Arc<Held>,
    ) -> Self {
        let keeps = Keeps {
            budget: Arc::clone(&held.budget),
            bytes: Mutex::default(),
        };
        Self {
            number,
            index,
            restored_at,
            rows,
            step,
            held,
            too_old: CancellationToken::new(),
            keeps,
        }
    }

    /// All of it for a client that knows nothing: a message for each instance, then the end
    /// (`agent.md` §11.1).
    pub(crate) fn snapshot(&self) -> impl Iterator<Item = Message> + Send {
        let rows = self.rows.iter().map(|row| row.body.clone());
        let end = std::iter::once_with(|| Payload::EndOfSnapshot(true).encoded());
        rows.chain(end).map(|payload| (self.index, payload))
    }

    /// What a client that has the version before needs to have this.
    pub(crate) fn step(&self) -> impl Iterator<Item = Message> + Send {
        self.step.iter().cloned()
    }

    /// Whether this is the version after `seen`.
    pub(crate) fn follows(&self, seen: &Self) -> bool {
        seen.number + 1 == self.number
    }
}

#[derive(Clone, Copy)]
enum Change<'a> {
    /// It came or differs.
    Present(&'a Row),
    Gone(&'a Row),
}

impl Change<'_> {
    /// Its payload, and how much of that is not the row's.
    fn payload(self) -> (Bytes, usize) {
        match self {
            Self::Present(row) => (row.body.clone(), 0),
            Self::Gone(Row { instance, .. }) => {
                let gone = ServiceHealth::gone(&instance.node, &instance.service);
                let payload = Payload::Health(gone.into()).encoded();
                let own = payload.len();
                (payload, own)
            }
        }
    }
}

/// What a client with the rows `old` has to be told to have `new`.
fn diff<'a>(old: &'a [Arc<Row>], new: &'a [Arc<Row>]) -> Vec<Change<'a>> {
    let mut changes = Vec::new();
    let mut old = old.iter().peekable();
    for row in new {
        while let Some(gone) = old.next_if(|o| o.key < row.key) {
            changes.push(Change::Gone(gone));
        }
        let before = old.next_if(|o| o.key == row.key);
        if before.is_none_or(|b| !Arc::ptr_eq(b, row) && b.body != row.body) {
            changes.push(Change::Present(row));
        }
    }
    changes.extend(old.map(|row| Change::Gone(row)));
    changes
}

/// The messages of changes: one alone is an event, more are a batch (`agent.md` §11.1, §11.6).
///
/// What takes more than [`PART_MAX`] goes in several messages. A client that waits with the index of
/// one is not woken by a second with the same (`agent.md` §11.4), so all but the last have the index
/// that the client has already: it wakes when it has everything.
// ruling: M10-Q10
struct Steps<'a> {
    before: u64,
    index: u64,
    changes: Peekable<std::vec::IntoIter<Change<'a>>>,
    /// What did not fit in the last message.
    left: Option<(Bytes, usize)>,
}

impl<'a> Steps<'a> {
    fn new(seen: &Version, index: u64, changes: Vec<Change<'a>>) -> Self {
        Self {
            before: seen.index,
            index,
            changes: changes.into_iter().peekable(),
            left: None,
        }
    }
}

impl Iterator for Steps<'_> {
    /// A message, and the bytes that were made for it.
    type Item = (Message, usize);

    fn next(&mut self) -> Option<Self::Item> {
        let first = self.left.take();
        let (first, own) = first.or_else(|| Some(self.changes.next()?.payload()))?;
        let mut size = first.len();
        let mut payloads = vec![first];
        for change in self.changes.by_ref() {
            let next = change.payload();
            size += next.0.len() + AROUND;
            if size > PART_MAX - AROUND {
                self.left = Some(next);
                break;
            }
            payloads.push(next.0);
        }
        let last = self.left.is_none();
        let index = if last { self.index } else { self.before };
        let (payload, own) = match payloads.pop() {
            Some(alone) if payloads.is_empty() => (alone, own),
            one => {
                payloads.extend(one);
                let all = batch(index, &payloads);
                let own = all.len();
                (all, own)
            }
        };
        Some(((index, payload), own))
    }
}

/// The way of one stream that has skipped versions (ruling M10-Q3). What is made for it is old, and
/// goes with the version that the stream has seen (ruling M10-Q20).
struct Way<'a> {
    steps: Steps<'a>,
    keeps: &'a Keeps,
    /// The bytes of the list of changes and of the last message.
    list: Arc<Held>,
    message: usize,
}

impl<'a> Way<'a> {
    fn new(seen: &'a Version, latest: &'a Version) -> Self {
        let changes = diff(&seen.rows, &latest.rows);
        let list = changes.capacity() * size_of::<Change<'_>>();
        seen.keeps.add(list);
        Self {
            steps: Steps::new(seen, latest.index, changes),
            keeps: &seen.keeps,
            list: Held::old(&seen.keeps.budget, list),
            message: 0,
        }
    }
}

impl Iterator for Way<'_> {
    /// [`End::Slow`] when there is no room, even without all older versions.
    type Item = Latest<Message>;

    fn next(&mut self) -> Option<Self::Item> {
        self.keeps.remove(std::mem::take(&mut self.message));
        let ((index, payload), own) = self.steps.next()?;
        self.keeps.add(own);
        self.message = own;
        let budget = &self.keeps.budget;
        let payload = if own == 0 {
            payload
        } else {
            counted(payload, &Held::old(budget, own))
        };
        let room = budget.make_room();
        Some(room.then_some((index, payload)).ok_or(End::Slow))
    }
}

impl Drop for Way<'_> {
    fn drop(&mut self) {
        let list = self.list.bytes.load(Ordering::Relaxed);
        self.keeps.remove(list + self.message);
    }
}

/// Why a view ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// The state was replaced: its subscribers begin anew (ruling M10-Q6).
    Restored,
    /// The service cannot be sent, with the text for the client.
    TooLarge(String),
    /// All views together hold as much as they may (ruling M10-Q11).
    Full,
    /// The end of one stream alone, which holds old versions for too long (ruling M10-Q20).
    Slow,
}

/// The latest version of a view, or its end.
pub(crate) type Latest<T = Arc<Version>> = Result<T, End>;

/// The version of the service `name` in `s` after `last`; `None` when nothing changed for its
/// subscribers. `index` is that of the service.
fn look(
    s: &Snapshot,
    name: &str,
    index: u64,
    last: &Version,
    budget: &Arc<Budget>,
) -> Result<Option<Version>, End> {
    let mut rows: Vec<Arc<Row>> = Vec::new();
    let mut old = last.rows.iter().peekable();
    let mut left = INSTANCES_MAX;
    for instance in with_checks(s, s.service_nodes(name), |_| true) {
        let node = node_key(&instance.node.node);
        let key = (node, fold(&instance.service.id));
        while old.next_if(|o| o.key < key).is_some() {}
        let before = old.next_if(|o| o.key == key);
        let row = match before {
            Some(row) if row.instance.is_same(&instance) => Arc::clone(row),
            _ => {
                let checks = instance.checks().into_iter().map(|c| &**c);
                let now = ServiceHealth::present(&instance.node, &instance.service, checks);
                let body = Payload::Health(now.into()).encoded();
                match before {
                    Some(row) if row.body == body => Arc::clone(row),
                    _ => {
                        let held = Held::now(budget, ROW + body.len())?;
                        Arc::new(Row {
                            key,
                            instance,
                            body: counted(body, &held),
                            held,
                        })
                    }
                }
            }
        };
        if row.body.len() + AROUND > MESSAGE_MAX {
            // unsu text
            return Err(End::TooLarge(format!(
                "one instance is larger than {} MiB by itself, which no agent takes: {WAY_OUT}",
                MESSAGE_MAX >> 20
            )));
        }
        let fits = left.checked_sub(row.body.len());
        left = fits.ok_or_else(|| {
            // unsu text
            let max = INSTANCES_MAX >> 20;
            End::TooLarge(format!("the instances take more than {max} MiB: {WAY_OUT}"))
        })?;
        rows.push(row);
    }
    rows.shrink_to_fit();
    let changes = diff(&last.rows, &rows);
    let first = last.number == 0;
    if changes.is_empty() && !first {
        return Ok(None);
    }
    // ruling: M10-Q14: without an instance the last change of the catalog. It is above the index of
    // the last version too, whatever changed.
    let index = if index > last.index && !(first && rows.is_empty()) {
        index
    } else {
        let catalog = s.table_index_for(&[Table::Nodes, Table::Services, Table::Checks]);
        catalog.max(1)
    };
    let pointers = rows.capacity() * size_of::<Arc<Row>>();
    let held = Held::now(budget, VERSION + pointers)?;
    let mut step = Vec::new();
    if !first {
        for ((index, mut payload), own) in Steps::new(last, index, changes) {
            if own > 0 {
                held.grow(own)?;
                payload = counted(payload, &held);
            }
            step.push((index, payload));
        }
    }
    let number = last.number + 1;
    Ok(Some(Version::new(
        number,
        index,
        s.restored_at(),
        rows,
        step,
        held,
    )))
}

/// One service, for all who subscribe to it; ends when the last of them drops it.
struct View {
    key: String,
    shared: Arc<Shared>,
    me: Weak<Self>,
    /// `None` until the first look.
    latest: watch::Receiver<Option<Latest>>,
    _held: Arc<Held>,
    _task: AbortOnDropHandle<()>,
}

impl Drop for View {
    fn drop(&mut self) {
        self.shared.leave(&self.key, &self.me);
    }
}

struct Shared {
    /// By [`fold`]ed name: any spelling of a service is one view.
    views: Mutex<HashMap<String, Weak<View>>>,
    budget: Arc<Budget>,
    too_large: Rare,
    full: Rare,
    slow: Rare,
}

impl Shared {
    /// Takes the view `me` out, so that the next subscriber gets a new one.
    fn leave(&self, key: &str, me: &Weak<View>) {
        let mut views = self.views.lock().unwrap_or_else(PoisonError::into_inner);
        if views.get(key).is_some_and(|view| view.ptr_eq(me)) {
            views.remove(key);
        }
    }

    /// The view `key`, a new one unless it runs.
    fn view(self: &Arc<Self>, key: &str, reader: &Reader) -> Latest<Arc<View>> {
        let mut views = self.views.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(view) = views.get(key).and_then(Weak::upgrade) {
            return Ok(view);
        }
        let held = Held::now(&self.budget, VIEW + 3 * key.len())?;
        let view = Arc::new_cyclic(|me| {
            let (latest, receiver) = watch::channel(None);
            let (shared, key, me) = (Arc::clone(self), key.to_owned(), me.clone());
            let task = run(
                Arc::clone(&shared),
                key.clone(),
                reader.clone(),
                me.clone(),
                latest,
            );
            View {
                key,
                shared,
                me,
                latest: receiver,
                _held: held,
                _task: AbortOnDropHandle::new(tokio::spawn(task)),
            }
        });
        views.insert(key.to_owned(), Arc::downgrade(&view));
        Ok(view)
    }

    /// Tells the operator why the view of `name`, or one stream of it, ended: a line a minute for each
    /// reason.
    fn log(&self, end: &End, name: &str) {
        match end {
            End::Restored => {}
            End::TooLarge(why) => {
                if let Some(left_out) = self.too_large.due() {
                    // unsu text
                    tracing::warn!(
                        left_out,
                        "agents cannot subscribe to the service {:?}: {why}",
                        logged(name)
                    );
                }
            }
            End::Full => {
                if let Some(left_out) = self.full.due() {
                    // unsu text
                    tracing::warn!(
                        left_out,
                        "the services that agents subscribe to take more than {} MiB, so some \
                         subscriptions are sent to another server, the last for {:?}",
                        self.budget.now_max >> 20,
                        logged(name)
                    );
                }
            }
            End::Slow => {
                if let Some(left_out) = self.slow.due() {
                    // unsu text
                    tracing::warn!(
                        left_out,
                        "agents read their subscriptions so slowly that old states of services take \
                         more than {} MiB: ended those that were furthest behind, the last for {:?}",
                        self.budget.old_max >> 20,
                        logged(name)
                    );
                }
            }
        }
    }
}

/// Looks at the service `name` whenever it changes, until its state is replaced or it is too large.
///
/// While it waits it keeps no snapshot, which would pin the whole store. As a blocking read does, it
/// pauses after each look ten times as long as that took, so that many writes in a row cost a tenth
/// of a processor (ruling M10-Q5).
async fn run(
    shared: Arc<Shared>,
    name: String,
    reader: Reader,
    me: Weak<View>,
    latest: watch::Sender<Option<Latest>>,
) {
    let mut last = Arc::new(Version::none(&shared.budget));
    let mut olds = Vec::new();
    let mut took = Duration::ZERO;
    let end = loop {
        let long = took >= LONG_RUN || many_checked(&reader.snapshot(), &name);
        let mut set = WatchSet::new();
        let (found, at) = offload(long, || {
            let start = Instant::now();
            let s = reader.snapshot();
            let index = watch_service(&s, &name, &mut set);
            let found = if last.number > 0 && s.restored_at() != last.restored_at {
                Err(End::Restored)
            } else {
                look(&s, &name, index, &last, &shared.budget)
            };
            took = start.elapsed();
            (found, s.index())
        })
        .await;
        let ended = Instant::now();
        match found {
            Ok(None) => {}
            Ok(Some(version)) => {
                let before = std::mem::replace(&mut last, Arc::new(version));
                latest.send_replace(Some(Ok(Arc::clone(&last))));
                shared.budget.replaced(before, &last.rows, &mut olds);
            }
            Err(end) => break end,
        }
        reader.watch(&set, at).await;
        let next = ended + pause(took);
        // A sleep that is over still takes up to 1 ms.
        if next > Instant::now() {
            tokio::time::sleep_until(next).await;
        }
    };
    shared.log(&end, &name);
    // First, so that whoever sees the end and asks again gets a new view.
    shared.leave(&name, &me);
    latest.send_replace(Some(Err(end)));
    shared.budget.replaced(last, &[], &mut olds);
}

/// What `Subscribe` takes at a server ([`crate::Server::subscriptions`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Subscriptions {
    /// The services that somebody subscribed to, each in one spelling.
    pub views: usize,
    /// The bytes held for them.
    pub bytes: usize,
    /// Those of old versions, which slow streams still hold.
    pub old_bytes: usize,
}

/// The views of a server: one for each service that someone subscribed to.
pub(crate) struct Views(Arc<Shared>);

impl Views {
    /// Views that hold at most `now_max` bytes together, and old versions `old_max`.
    fn new(now_max: usize, old_max: usize) -> Self {
        Self(Arc::new(Shared {
            views: Mutex::default(),
            budget: Arc::new(Budget::new(now_max, old_max)),
            too_large: Rare::default(),
            full: Rare::default(),
            slow: Rare::default(),
        }))
    }

    pub(crate) fn subscriptions(&self) -> Subscriptions {
        let views = &self.0.views;
        Subscriptions {
            views: views.lock().unwrap_or_else(PoisonError::into_inner).len(),
            bytes: self.0.budget.now.load(Ordering::Relaxed),
            old_bytes: self.0.budget.old.load(Ordering::Relaxed),
        }
    }

    /// A subscription to the service `name`, in any spelling, once there is something to say.
    ///
    /// # Errors
    /// [`End::Full`] when there is no room for a view of the service.
    pub(crate) async fn subscribe(&self, reader: &Reader, name: &str) -> Latest<Subscription> {
        let key = fold(name);
        loop {
            let view = self.0.view(&key, reader);
            let view = view.inspect_err(|end| self.0.log(end, name))?;
            let mut latest = view.latest.clone();
            // An error is the end of the view's task.
            let first = latest.wait_for(Option::is_some).await;
            let first = first.ok().and_then(|latest| latest.clone());
            let old = match first {
                Some(Ok(version)) if version.restored_at != reader.snapshot().restored_at() => {
                    // It has not seen the restore yet: only what comes after its end is new.
                    let ended = |latest: &Option<Latest>| matches!(latest, Some(Err(_)));
                    drop(latest.wait_for(ended).await);
                    true
                }
                Some(Err(End::Restored)) => true,
                _ => false,
            };
            if !old {
                return Ok(Subscription { latest, view });
            }
        }
    }
}

impl Default for Views {
    fn default() -> Self {
        Self::new(NOW_MAX, OLD_MAX)
    }
}

/// A place at a view, which runs while there is one.
pub(crate) struct Subscription {
    latest: watch::Receiver<Option<Latest>>,
    view: Arc<View>,
}

impl Subscription {
    /// The latest version; [`changed`](Self::changed) then waits for the next.
    pub(crate) fn latest(&mut self) -> Latest {
        let latest = self.latest.borrow_and_update().clone();
        // A task that is gone without a word ended by a panic.
        let gone = self.latest.has_changed().is_err();
        latest
            .filter(|latest| latest.is_err() || !gone)
            .unwrap_or(Err(End::Restored))
    }

    /// Waits until [`latest`](Self::latest) has something new.
    pub(crate) async fn changed(&mut self) {
        drop(self.latest.changed().await);
    }

    /// Whether the view has ended, and why.
    pub(crate) fn ended(&self) -> Option<End> {
        self.latest.borrow().as_ref()?.as_ref().err().cloned()
    }

    /// The end of a stream that is too slow, and a line in the log.
    pub(crate) fn slow(&self) -> End {
        self.view.shared.log(&End::Slow, &self.view.key);
        End::Slow
    }
}

/// What a client that has `seen` needs to have `latest`, not the version after it: a way of its own.
// rulings: M10-Q3, Q5: a comparison of many rows is long work.
pub(crate) async fn way<'a>(
    seen: &'a Version,
    latest: &'a Version,
) -> impl Iterator<Item = Latest<Message>> + Send + 'a {
    offload(many(&latest.rows), || Way::new(seen, latest)).await
}

#[cfg(test)]
mod tests;
