//! The events of users (`events.md` §2): their bytes, whom they are for, and the last of them.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::mem::take;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use kiyome_codec::{Options, from_slice_partial, to_vec_with};
use serde::{Deserialize, Serialize, Serializer};
use tokio::sync::broadcast::{self, error::RecvError};
use tokio::sync::{mpsc, watch};
use tokio::task::spawn_blocking;
use tokio::time::{Instant, timeout};
use tracing::{debug, error, warn};
use unsu_server::{GossipEvent, Rare, USER_EVENT};
use unsu_state::go_regex;
use unsu_structs::go;
use uuid::Uuid;

use crate::Local;
use crate::local::tags;

/// The most bytes of a payload (`events.md` §2.4).
pub const PAYLOAD_MAX: usize = 300;

/// How many events an agent keeps (`events.md` §2.2).
const KEPT: usize = 256;

/// The event of `consul exec`, which no list has (`events.md` §4).
const REMOTE_EXEC: &str = "_rexec";

/// How many of those wait for who runs them (unsu value).
const REMOTE_EXEC_QUEUE: usize = 16;

/// How many compiled patterns are kept (unsu value).
const PATTERNS: usize = 64;

/// How long the patterns of one event may search (unsu value). One that the small automaton of the crate does
/// not fit takes the time of its text times its size.
const LOOKS: Duration = Duration::from_millis(250);

/// The longest ID or tag that a pattern looks at, as one search cannot be ended (unsu value).
const TEXT_MAX: usize = 16 << 10;

/// The version of an event as here.
const VERSION: i64 = 1;

/// An event of a user. Its `Debug` has no payload, which can hold anything (SEC-004).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Event {
    /// The one that its sender drew.
    pub id: Uuid,
    /// The name without the prefix of the wire.
    pub name: String,
    /// What the sender put in.
    pub payload: Vec<u8>,
    /// The pattern for the names of nodes; empty for all.
    pub node: String,
    /// The pattern for the IDs of services; empty for none needed.
    pub service: String,
    /// The pattern for the tags of these services.
    pub tag: String,
    /// The version of the format.
    pub version: i64,
    /// The time on the clock of the events; 0 before it is sent.
    pub ltime: u64,
}

impl fmt::Debug for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Event")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("payload", &self.payload.len())
            .finish_non_exhaustive()
    }
}

/// As `/v1/event/*` shows it.
impl Serialize for Event {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        #[serde(rename_all = "PascalCase")]
        struct Shown<'a> {
            #[serde(rename = "ID")]
            id: String,
            name: &'a str,
            payload: Option<go::Bytes>,
            node_filter: &'a str,
            service_filter: &'a str,
            tag_filter: &'a str,
            version: i64,
            #[serde(rename = "LTime")]
            ltime: u64,
        }
        let has_payload = !self.payload.is_empty();
        Shown {
            id: self.id.to_string(),
            name: &self.name,
            payload: has_payload.then(|| go::Bytes(self.payload.clone())),
            node_filter: &self.node,
            service_filter: &self.service,
            tag_filter: &self.tag,
            version: self.version,
            ltime: self.ltime,
        }
        .serialize(s)
    }
}

/// A payload of more than [`PAYLOAD_MAX`] bytes (`events.md` §2.4).
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "Event payload too large, received {0} bytes, max size: {PAYLOAD_MAX} bytes. User events should be kept small for efficient gossip propagation."
)]
pub struct TooLong(pub usize);

/// The body of an event on the wire (`gossip.md` §13.4).
#[derive(Default, Deserialize)]
#[serde(default)]
struct Wire {
    #[serde(rename = "ID")]
    id: Option<String>,
    n: Option<String>,
    nf: Option<String>,
    p: Option<go::Bytes>,
    sf: Option<String>,
    tf: Option<String>,
    v: Option<i64>,
}

/// The event with this name and payload in the gossip pool, or `None` for what is no event of a user or
/// cannot be read.
#[must_use]
pub fn decode(serf_name: &str, payload: &[u8], ltime: u64) -> Option<Event> {
    serf_name.strip_prefix(USER_EVENT)?;
    // Only a map: in a list the fields would have no names.
    if !matches!(payload.first()?, 0x80..=0x8f | 0xde | 0xdf) {
        return None;
    }
    let (wire, _) = from_slice_partial::<Wire>(payload).ok()?;
    Some(Event {
        id: Uuid::try_parse(wire.id.as_deref()?).ok()?,
        name: wire.n.unwrap_or_default(),
        payload: wire.p.unwrap_or_default().0,
        node: wire.nf.unwrap_or_default(),
        service: wire.sf.unwrap_or_default(),
        tag: wire.tf.unwrap_or_default(),
        version: wire.v.unwrap_or_default(),
        ltime,
    })
}

/// The name and the payload of `e` in the gossip pool. Unlike all else that agents send, its texts are
/// written as `str8` and its payload as `bin` (`gossip.md` §13.4), which the codec only reads.
///
/// # Errors
/// The payload is too long. Whether the whole is, says the pool.
pub fn encode(e: &Event) -> Result<(String, Vec<u8>), TooLong> {
    if e.payload.len() > PAYLOAD_MAX {
        return Err(TooLong(e.payload.len()));
    }
    let id = e.id.to_string();
    let fields: [(&str, bool, &[u8]); 6] = [
        ("ID", false, id.as_bytes()),
        ("n", false, e.name.as_bytes()),
        ("nf", false, e.node.as_bytes()),
        ("p", true, &e.payload),
        ("sf", false, e.service.as_bytes()),
        ("tf", false, e.tag.as_bytes()),
    ];
    let mut out = vec![0x81];
    for (key, binary, value) in fields {
        if value.is_empty() {
            continue;
        }
        if let Some(head) = out.first_mut() {
            *head += 1;
        }
        write(&mut out, false, key.as_bytes());
        write(&mut out, binary, value);
    }
    write(&mut out, false, b"v");
    out.extend(to_vec_with(&e.version, Options::consul()).unwrap_or_default());
    Ok((format!("{USER_EVENT}{}", e.name), out))
}

/// Appends `value` as msgpack.
fn write(out: &mut Vec<u8>, binary: bool, value: &[u8]) {
    let (short, medium, long) = if binary {
        (0xc4, 0xc5, 0xc6)
    } else {
        (0xd9, 0xda, 0xdb)
    };
    match (u8::try_from(value.len()), u16::try_from(value.len())) {
        (Ok(n @ 0..32), _) if !binary => out.push(0xa0 + n),
        (Ok(n), _) => out.extend([short, n]),
        (_, Ok(n)) => {
            out.push(medium);
            out.extend(n.to_be_bytes());
        }
        _ => {
            out.push(long);
            out.extend(u32::try_from(value.len()).unwrap_or(u32::MAX).to_be_bytes());
        }
    }
    out.extend(value);
}

/// Why it cannot be said whom an event is for.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unclear {
    /// A filter of this kind is no pattern that unsu knows.
    #[error("Invalid {0} filter: {1}")]
    Pattern(&'static str, String),
    /// A tag without a service.
    #[error("Cannot provide tag filter without service filter")]
    TagAlone,
    /// More than this agent looks through for one event.
    #[error("unsu: the filters take too long")]
    TooLong,
}

/// Refuses an event whose filters cannot be read.
///
/// # Errors
/// What `PUT /v1/event/fire` says (`events.md` §2.5).
pub fn check_filters(e: &Event) -> Result<(), Unclear> {
    Patterns::default().filters(e).map(drop)
}

type Regex = Arc<regex::bytes::Regex>;

/// The patterns compiled last, the newest at the end, also those that are none.
#[derive(Default)]
struct Patterns(VecDeque<(String, Result<Regex, String>)>);

impl Patterns {
    /// The pattern `text`, `None` for an empty one.
    fn get(&mut self, kind: &'static str, text: &str) -> Result<Option<Regex>, Unclear> {
        if text.is_empty() {
            return Ok(None);
        }
        let known = self.0.iter().position(|(known, _)| known == text);
        let entry = known.and_then(|at| self.0.remove(at));
        let entry = entry.unwrap_or_else(|| (text.to_owned(), go_regex(text).map(Arc::new)));
        let found = entry.1.clone();
        if self.0.len() == PATTERNS {
            self.0.pop_front();
        }
        self.0.push_back(entry);
        found.map(Some).map_err(|why| Unclear::Pattern(kind, why))
    }

    /// Those of node, service and tag.
    fn filters(&mut self, e: &Event) -> Result<[Option<Regex>; 3], Unclear> {
        if e.service.is_empty() && !e.tag.is_empty() {
            return Err(Unclear::TagAlone);
        }
        Ok([
            self.get("node", &e.node)?,
            self.get("service", &e.service)?,
            self.get("tag", &e.tag)?,
        ])
    }

    /// Whether `e` is for the node `node` with the services of `local` (`events.md` §2.1). Nothing but
    /// the IDs and tags of services counts.
    fn mean(&mut self, e: &Event, node: &str, local: &Local) -> Result<bool, Unclear> {
        let [by_node, by_service, by_tag] = self.filters(e)?;
        if by_node.is_some_and(|re| !re.is_match(node.as_bytes())) {
            return Ok(false);
        }
        let Some(by_service) = by_service else {
            return Ok(true);
        };
        let begun = Instant::now();
        let matches = |re: &Regex, text: &str| {
            if text.len() > TEXT_MAX || LOOKS.checked_sub(begun.elapsed()).is_none() {
                return Err(Unclear::TooLong);
            }
            Ok(re.is_match(text.as_bytes()))
        };
        // Many services can have the same tag.
        let mut asked = HashSet::new();
        for (_, s) in local.services() {
            if !matches(&by_service, &s.service.id)? {
                continue;
            }
            let Some(by_tag) = &by_tag else {
                return Ok(true);
            };
            for tag in tags(&s.service) {
                if asked.insert(tag.as_str()) && matches(by_tag, tag)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

/// Events in the order in which they came, all of them or those of one name.
#[derive(Debug)]
pub struct List {
    /// That of the last event, which says nothing about before and after.
    pub index: u64,
    /// The events.
    pub events: Box<[Arc<Event>]>,
    json: OnceLock<Bytes>,
}

impl List {
    fn new(events: Box<[Arc<Event>]>) -> Arc<Self> {
        Arc::new(Self {
            index: events.last().map_or(1, |e| index(e.id)),
            events,
            json: OnceLock::new(),
        })
    }

    /// The answer of `/v1/event/list`, made once for all readers.
    #[must_use]
    pub fn json(&self) -> Bytes {
        let make = || serde_json::to_vec(&self.events).unwrap_or_default().into();
        self.json.get_or_init(make).clone()
    }
}

/// `X-Consul-Index` of a list that ends with the event `id` (`events.md` §2.3).
// ruling: M14-Q2
fn index(id: Uuid) -> u64 {
    let (first, last) = id.as_u64_pair();
    first ^ last
}

/// The events that were for this agent. Clones share them.
#[derive(Clone)]
pub struct Events(Arc<Inner>);

struct Inner {
    kept: Mutex<Kept>,
    /// Another event is there.
    grown: watch::Sender<()>,
    remote_exec: Mutex<Option<mpsc::Sender<Arc<Event>>>>,
    /// The events that this agent did not look at.
    lost: AtomicU64,
}

#[derive(Default)]
struct Kept {
    events: VecDeque<Arc<Event>>,
    /// The lists that were asked for since the last event, by name; none that is empty, so no more than
    /// there are events.
    lists: HashMap<Option<String>, Arc<List>>,
}

impl Default for Events {
    fn default() -> Self {
        Self(Arc::new(Inner {
            kept: Mutex::default(),
            grown: watch::Sender::new(()),
            remote_exec: Mutex::default(),
            lost: AtomicU64::new(0),
        }))
    }
}

impl Events {
    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.0.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The last events, or the last of them with this `name`.
    #[must_use]
    pub fn list(&self, name: Option<&str>) -> Arc<List> {
        let mut kept = self.kept();
        let key = name.map(str::to_owned);
        if let Some(list) = kept.lists.get(&key) {
            return Arc::clone(list);
        }
        let all = kept.events.iter();
        let named = all.filter(|e| name.is_none_or(|name| e.name == name));
        let list = List::new(named.cloned().collect());
        if !list.events.is_empty() {
            kept.lists.insert(key, Arc::clone(&list));
        }
        list
    }

    /// As [`Self::list`], once its index is not `index`, or after `wait`.
    pub async fn changed(&self, name: Option<&str>, index: u64, wait: Duration) -> Arc<List> {
        let mut grown = self.0.grown.subscribe();
        let other = async {
            loop {
                let list = self.list(name);
                if list.index != index {
                    return list;
                }
                if grown.changed().await.is_err() {
                    return list;
                }
            }
        };
        match timeout(wait, other).await {
            Ok(list) => list,
            Err(_) => self.list(name),
        }
    }

    /// The events of `consul exec` from now on, for the one that runs them; those before are gone.
    #[must_use]
    pub fn remote_exec(&self) -> mpsc::Receiver<Arc<Event>> {
        let (tx, rx) = mpsc::channel(REMOTE_EXEC_QUEUE);
        let mut slot = self.0.remote_exec.lock();
        **slot.as_mut().unwrap_or_else(PoisonError::get_mut) = Some(tx);
        rx
    }

    /// How many events this agent had no time for.
    #[must_use]
    pub fn lost(&self) -> u64 {
        self.0.lost.load(Ordering::Relaxed)
    }

    /// Whether `e` found a place.
    fn add(&self, e: Event) -> bool {
        let e = Arc::new(e);
        if e.name == REMOTE_EXEC {
            let slot = self.0.remote_exec.lock();
            let slot = slot.unwrap_or_else(PoisonError::into_inner);
            // Without one who runs them they are for nobody.
            let full = |tx: &mpsc::Sender<_>| {
                matches!(tx.try_send(e), Err(mpsc::error::TrySendError::Full(_)))
            };
            return !slot.as_ref().is_some_and(full);
        }
        {
            let mut kept = self.kept();
            if kept.events.len() == KEPT {
                kept.events.pop_front();
            }
            kept.events.push_back(e);
            kept.lists.clear();
        }
        self.0.grown.send_replace(());
        true
    }

    /// Reads the events of the pool for the node `node`, which has the services of `local` at that
    /// moment. It waits for nobody but the pool.
    pub(crate) async fn follow(
        &self,
        mut events: broadcast::Receiver<GossipEvent>,
        node: &str,
        local: impl Fn() -> Local,
    ) {
        let mut patterns = Patterns::default();
        let node: Arc<str> = node.into();
        let [unread, unclear, long, version, lost] = [(); 5].map(|()| Rare::default());
        let missed = |n: u64| {
            self.0.lost.fetch_add(n, Ordering::Relaxed);
            if lost.due().is_some() {
                // unsu text
                warn!(
                    all = self.lost(),
                    "events of users were lost: more came than this agent could take"
                );
            }
        };
        loop {
            let (name, payload, ltime) = match events.recv().await {
                Ok(GossipEvent::User {
                    name,
                    payload,
                    ltime,
                }) => (name, payload, ltime),
                Ok(_) => continue,
                Err(RecvError::Lagged(n)) => {
                    missed(n);
                    continue;
                }
                Err(RecvError::Closed) => return,
            };
            let Some(wire_name) = name.strip_prefix(USER_EVENT) else {
                continue;
            };
            let Some(e) = decode(&name, &payload, ltime) else {
                if let Some(left_out) = unread.due() {
                    error!(event = ?wire_name, left_out, "Failed to decode event");
                }
                continue;
            };
            if e.version != VERSION
                && let Some(left_out) = version.due()
            {
                let (event, version) = (&e.name, e.version);
                warn!(
                    ?event,
                    version, left_out, "Event version may have unsupported features"
                );
            }
            let (e, meant) = if [&e.node, &e.service, &e.tag].iter().all(|f| f.is_empty()) {
                (e, Ok(true))
            } else {
                // A search can take long, and a worker has others to serve.
                let (mut own, node, local) = (take(&mut patterns), Arc::clone(&node), local());
                let look = spawn_blocking(move || {
                    let meant = own.mean(&e, &node, &local);
                    (own, e, meant)
                });
                // One that panicked has said so.
                let Ok((own, e, meant)) = look.await else {
                    continue;
                };
                patterns = own;
                (e, meant)
            };
            match meant {
                Ok(true) => {
                    debug!(event = ?e.name, id = %e.id, "new event");
                    if !self.add(e) {
                        missed(1);
                    }
                }
                Ok(false) => {}
                // ruling: M14-Q1: in doubt a node does not take part.
                Err(Unclear::TooLong) => {
                    if let Some(left_out) = long.due() {
                        // unsu text
                        error!(
                            event = ?e.name,
                            left_out,
                            "the filters of an event take too long for the services of this agent; it does not take part"
                        );
                    }
                }
                Err(why) => {
                    if let Some(left_out) = unclear.due() {
                        let kind = match why {
                            Unclear::Pattern(kind, _) => kind,
                            Unclear::TagAlone | Unclear::TooLong => "tag",
                        };
                        error!(event = ?e.name, left_out, "Failed to parse {kind} filter for event");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
