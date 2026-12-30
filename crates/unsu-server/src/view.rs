//! Views (STS-5; rulings M10-Q2, Q3, Q5, Q6, Q10, Q11, Q14): what the subscribers of a service are
//! told, made once for all of them.
//!
//! A view looks at the state when its service changes, compares it with what it had, and publishes
//! the latest [`Version`]. There is no queue: a stream sends the way from the version it sent last to
//! the latest, however many were between. The apply of Raft knows nothing of views.

use std::collections::HashMap;
use std::iter::Peekable;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use bytes::Bytes;
use kiyome_state::WatchSet;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::task::AbortOnDropHandle;
use unsu_rpc::subscribe::{Payload, ServiceHealth, batch};
use unsu_state::{Reader, Snapshot, Table, TableIndexFor as _, fold, node_key};

use crate::endpoints::{
    INSTANCES_MAX, Instance, LONG_RUN, above_limit, many_checked, pause, watch_service, with_checks,
};
use crate::offload::offload;
use crate::raft::logged;
use crate::rare::Rare;

/// The bytes of the rows of all views, old ones that a slow stream still holds included (unsu value).
// ruling: M10-Q11
const HELD_MAX: usize = 256 << 20;

/// The most bytes of a message, but for one with a single row (unsu value).
// ruling: M10-Q10
const PART_MAX: usize = 1 << 20;

/// The longest message that an agent takes (`agent.md` §11.4).
// ruling: M10-Q10
const MESSAGE_MAX: usize = 8 << 20;

/// More than a message, or an event of a batch, has beside its payload; and more than the payload of
/// an instance that went is longer than that of the same one before.
const AROUND: usize = 24;

/// Bytes that count in [`Shared::held`] until this is dropped.
struct Held(Arc<AtomicUsize>, usize);

impl Held {
    fn new(held: &Arc<AtomicUsize>, bytes: usize) -> Self {
        held.fetch_add(bytes, Ordering::Relaxed);
        Self(Arc::clone(held), bytes)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::Relaxed);
    }
}

/// An instance as it is sent.
struct Row {
    /// The keys of its node and of the service's ID: the order of the rows.
    key: (String, String),
    instance: Instance,
    /// The encoded payload.
    body: Bytes,
    _held: Held,
}

/// A message: its index and its encoded payload.
pub(crate) type Message = (u64, Bytes);

/// What a view knows at one time.
#[derive(Default)]
pub(crate) struct Version {
    /// 1 for the first.
    number: u64,
    /// Rises with each version.
    pub(crate) index: u64,
    restored_at: u64,
    rows: Vec<Arc<Row>>,
    /// The way from the version before.
    step: Vec<Message>,
    _held: Option<Held>,
}

impl Version {
    /// All of it for a client that knows nothing: a message for each instance, then the end
    /// (`agent.md` §11.1).
    pub(crate) fn snapshot(&self) -> impl Iterator<Item = Message> + Send {
        let rows = self.rows.iter().map(|row| row.body.clone());
        let end = std::iter::once_with(|| Payload::EndOfSnapshot(true).encoded());
        rows.chain(end).map(|payload| (self.index, payload))
    }

    /// What a client that has `seen` needs to have this; nothing, if both are the same to it.
    pub(crate) fn from<'a>(
        &'a self,
        seen: &'a Self,
    ) -> Box<dyn Iterator<Item = Message> + Send + 'a> {
        if seen.number + 1 == self.number {
            Box::new(self.step.iter().cloned())
        } else {
            Box::new(Steps::new(seen, self.index, diff(&seen.rows, &self.rows)))
        }
    }
}

#[derive(Clone, Copy)]
enum Change<'a> {
    /// It came or differs.
    Present(&'a Row),
    Gone(&'a Row),
}

impl Change<'_> {
    fn payload(self) -> Bytes {
        match self {
            Self::Present(row) => row.body.clone(),
            Self::Gone(Row { instance, .. }) => {
                let gone = ServiceHealth::gone(&instance.node, &instance.service);
                Payload::Health(gone.into()).encoded()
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
    left: Option<Bytes>,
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
    type Item = Message;

    fn next(&mut self) -> Option<Message> {
        let first = self.left.take();
        let first = first.or_else(|| Some(self.changes.next()?.payload()))?;
        let mut size = first.len();
        let mut payloads = vec![first];
        for change in self.changes.by_ref() {
            let payload = change.payload();
            size += payload.len() + AROUND;
            if size > PART_MAX - AROUND {
                self.left = Some(payload);
                break;
            }
            payloads.push(payload);
        }
        let last = self.left.is_none();
        let index = if last { self.index } else { self.before };
        let payload = match payloads.pop() {
            Some(alone) if payloads.is_empty() => alone,
            one => {
                payloads.extend(one);
                batch(index, &payloads)
            }
        };
        Some((index, payload))
    }
}

/// Why a view ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// The state was replaced: its subscribers begin anew (ruling M10-Q6).
    Restored,
    /// The service cannot be sent, with the text for the client.
    TooLarge(String),
}

/// The latest version of a view, or its end.
pub(crate) type Latest = Result<Arc<Version>, End>;

/// The version of the service `name` in `s` after `last`; `None` when nothing changed for its
/// subscribers. `index` is that of the service.
fn look(
    s: &Snapshot,
    name: &str,
    index: u64,
    last: &Version,
    held: &Arc<AtomicUsize>,
) -> Result<Option<Version>, End> {
    let mut rows = Vec::new();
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
                    _ => Arc::new(Row {
                        key,
                        instance,
                        _held: Held::new(held, body.len()),
                        body,
                    }),
                }
            }
        };
        if row.body.len() + AROUND > MESSAGE_MAX {
            // unsu text
            return Err(End::TooLarge(format!(
                "one instance is larger than {} MiB by itself, which no agent takes",
                MESSAGE_MAX >> 20
            )));
        }
        let fits = left.checked_sub(row.body.len());
        left = fits.ok_or_else(|| End::TooLarge(above_limit("")))?;
        rows.push(row);
    }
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
    let (step, own) = if first {
        (Vec::new(), 0)
    } else {
        // The body of a row is counted with the row.
        let shared = matches!(*changes, [Change::Present(_)]);
        let step: Vec<_> = Steps::new(last, index, changes).collect();
        let bytes = step.iter().map(|(_, payload)| payload.len()).sum();
        (step, if shared { 0 } else { bytes })
    };
    Ok(Some(Version {
        number: last.number + 1,
        index,
        restored_at: s.restored_at(),
        rows,
        step,
        _held: Some(Held::new(held, own)),
    }))
}

/// One service, for all who subscribe to it; ends when the last of them drops it.
struct View {
    key: String,
    shared: Arc<Shared>,
    me: Weak<Self>,
    /// `None` until the first look.
    latest: watch::Receiver<Option<Latest>>,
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
    held: Arc<AtomicUsize>,
    held_max: usize,
    too_large: Rare,
}

impl Shared {
    /// Takes the view `me` out, so that the next subscriber gets a new one.
    fn leave(&self, key: &str, me: &Weak<View>) {
        let mut views = self.views.lock().unwrap_or_else(PoisonError::into_inner);
        if views.get(key).is_some_and(|view| view.ptr_eq(me)) {
            views.remove(key);
        }
    }

    /// The view `key`, a new one unless it runs; `None` for a new one above [`HELD_MAX`].
    fn view(self: &Arc<Self>, key: &str, reader: &Reader) -> Option<Arc<View>> {
        let mut views = self.views.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(view) = views.get(key).and_then(Weak::upgrade) {
            return Some(view);
        }
        if self.held.load(Ordering::Relaxed) >= self.held_max {
            return None;
        }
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
                _task: AbortOnDropHandle::new(tokio::spawn(task)),
            }
        });
        views.insert(key.to_owned(), Arc::downgrade(&view));
        Some(view)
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
    let mut last = Arc::new(Version::default());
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
                look(&s, &name, index, &last, &shared.held)
            };
            took = start.elapsed();
            (found, s.index())
        })
        .await;
        let ended = Instant::now();
        match found {
            Ok(None) => {}
            Ok(Some(version)) => {
                last = Arc::new(version);
                latest.send_replace(Some(Ok(Arc::clone(&last))));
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
    if let End::TooLarge(why) = &end
        && let Some(left_out) = shared.too_large.due()
    {
        // unsu text
        tracing::warn!(
            left_out,
            "agents cannot subscribe to the service {:?}: {why}",
            logged(&name)
        );
    }
    // First, so that whoever sees the end and asks again gets a new view.
    shared.leave(&name, &me);
    latest.send_replace(Some(Err(end)));
}

/// The views of a server: one for each service that someone subscribed to.
pub(crate) struct Views(Arc<Shared>);

impl Views {
    /// Without a new view while all hold `held_max` bytes.
    fn new(held_max: usize) -> Self {
        Self(Arc::new(Shared {
            views: Mutex::default(),
            held: Arc::default(),
            held_max,
            too_large: Rare::default(),
        }))
    }

    /// A subscription to the service `name`, in any spelling, once there is something to say.
    /// `None` when the rows of all views are at their limit and the service has no view yet (ruling
    /// M10-Q11).
    pub(crate) async fn subscribe(&self, reader: &Reader, name: &str) -> Option<Subscription> {
        let key = fold(name);
        loop {
            let view = self.0.view(&key, reader)?;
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
                return Some(Subscription {
                    latest,
                    _view: view,
                });
            }
        }
    }
}

impl Default for Views {
    fn default() -> Self {
        Self::new(HELD_MAX)
    }
}

/// A place at a view, which runs while there is one.
pub(crate) struct Subscription {
    latest: watch::Receiver<Option<Latest>>,
    _view: Arc<View>,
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
}

#[cfg(test)]
mod tests;
