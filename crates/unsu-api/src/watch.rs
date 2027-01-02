//! Watches (`events.md` §3): what is watched, and the loop that tells of each change. The command
//! `watch` and the agent share both; what they do with a change is theirs.

use std::collections::BTreeMap;
use std::hash::{BuildHasher as _, RandomState};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use hyper::body::Bytes;
use kiyome_core::Env;
use kiyome_core::rng::below;
use percent_encoding::utf8_percent_encode;
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Map, Value};
use tokio::sync::watch::Sender;
use tokio::time::{Instant, sleep, sleep_until, timeout};

use crate::client::{ANSWER, BEYOND_WAIT, Body, KEY, SEGMENT};
use crate::error::go_escapes;
use crate::{Client, Error, Secret, check_key};

/// How long the agent may wait for a change: what it does without being told (`http-api.md` §3.4.1).
const WAIT: Duration = Duration::from_secs(300);

/// From one question to the next, if all are answered at once (unsu value).
const APART: Duration = Duration::from_secs(1);

/// The waits after an error, and after each one that follows it (ruling M14-Q5).
const AGAIN: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(20)];

/// The longest answer (unsu value).
pub const ANSWER_MAX: usize = 32 << 20;

/// What is watched, and how it is asked for. No `Debug`: a token is in it.
#[derive(Clone, PartialEq, Eq)]
pub struct Watch {
    /// The type with its parameters.
    pub what: What,
    /// The datacenter to ask; empty for that of the agent.
    pub datacenter: String,
    /// The token to ask with; empty for none.
    pub token: Secret,
    /// Whether any server may answer.
    pub stale: bool,
}

/// The types of watches with their parameters (`events.md` §3.1). An empty filter lets all through.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(missing_docs, reason = "the names of the parameters")]
pub enum What {
    /// One key.
    Key(String),
    /// All keys that begin so.
    KeyPrefix(String),
    /// The names of all services, with their tags.
    Services { filter: String },
    /// All nodes.
    Nodes { filter: String },
    /// The instances of a service, with their checks.
    Service {
        service: String,
        tags: Vec<String>,
        passing: bool,
        filter: String,
    },
    /// Checks.
    Checks { of: Of, filter: String },
    /// The events of this name; empty for all.
    Event(String),
    /// A service of the agent that is asked.
    AgentService(String),
}

/// Which checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Of {
    /// All.
    All,
    /// Those of a service.
    Service(String),
    /// Those in a state.
    State(String),
}

/// A state of what is watched.
#[derive(Clone)]
pub struct Seen {
    /// What a handler gets as `CONSUL_INDEX`.
    pub index: u64,
    /// What it gets to read: JSON on one line, with its line feed.
    pub body: Bytes,
}

/// An answer of the HTTP API.
pub struct Answer {
    /// The body; `None` for a 404 of the KV.
    pub body: Option<Bytes>,
    /// `X-Consul-Index`, or 0.
    pub index: u64,
    /// `X-Consul-ContentHash`, which stands for an index at `/v1/agent/service`.
    pub hash: Option<String>,
}

/// What [`Asks::get`] gives.
pub type Asked<'a> = Pin<Box<dyn Future<Output = Result<Answer, String>> + Send + 'a>>;

/// Who answers: a [`Client`], or the router in an agent.
pub trait Asks: Send + Sync {
    /// Asks for `path`, which has its query, with `token` if that is not empty. An answer that is no
    /// success, or longer than [`ANSWER_MAX`], is an error. How long it takes is the caller's matter.
    fn get<'a>(&'a self, path: String, token: &'a Secret) -> Asked<'a>;
}

/// It sends the token of its own settings.
impl Asks for Client {
    fn get<'a>(&'a self, path: String, token: &'a Secret) -> Asked<'a> {
        Box::pin(async move {
            if !token.is_empty() {
                // unsu text
                return Err("a token of the watch's own cannot be used here".to_owned());
            }
            let sent = self.call(Method::GET, &path, Vec::new(), Body::None, None);
            let mut answer = match sent.await {
                // `http-api.md` §3.1: only that of the KV has an index.
                Err(Error::Status {
                    code: 404,
                    index: Some(index),
                    ..
                }) => {
                    return Ok(Answer {
                        body: None,
                        index,
                        hash: None,
                    });
                }
                sent => sent.map_err(|e| e.to_string())?,
            };
            let (index, hash) = (answer.index().unwrap_or(0), answer.hash());
            let mut body = Vec::new();
            while let Some(part) = answer.chunk().await.map_err(|e| e.to_string())? {
                if body.len() + part.len() > ANSWER_MAX {
                    // unsu text
                    return Err(format!("the answer is longer than {ANSWER_MAX} bytes"));
                }
                body.extend_from_slice(&part);
            }
            Ok(Answer {
                body: Some(body.into()),
                index,
                hash,
            })
        })
    }
}

/// Takes the parameter `name` out of `params`. A list of one stands for what is in it, as at Consul.
fn take(params: &mut Map<String, Value>, name: &str) -> Value {
    match params.remove(name) {
        Some(Value::Array(mut list)) if list.len() == 1 => list.pop().unwrap_or_default(),
        value => value.unwrap_or_default(),
    }
}

fn text(params: &mut Map<String, Value>, name: &str) -> Result<String, String> {
    match take(params, name) {
        Value::Null => Ok(String::new()),
        Value::String(text) => Ok(text),
        _ => Err(format!("Expecting {name} to be a string")),
    }
}

/// A text that has to be there; `called` is its name in the error.
fn needed(params: &mut Map<String, Value>, name: &str, called: &str) -> Result<String, String> {
    let text = text(params, name)?;
    if text.is_empty() {
        return Err(format!("Must specify a single {called} to watch"));
    }
    Ok(text)
}

fn flag(params: &mut Map<String, Value>, name: &str) -> Result<bool, String> {
    match take(params, name) {
        Value::Null => Ok(false),
        Value::Bool(flag) => Ok(flag),
        _ => Err(format!("Expecting {name} to be a boolean")),
    }
}

/// One text, or a list of them.
fn tags(params: &mut Map<String, Value>) -> Result<Vec<String>, String> {
    let list = match take(params, "tag") {
        Value::Null => Vec::new(),
        Value::Array(list) => list,
        one => vec![one],
    };
    let texts = list.into_iter().map(|tag| match tag {
        Value::String(tag) => Ok(tag),
        // unsu text
        _ => Err("Expecting tag to be a string or a list of strings".to_owned()),
    });
    texts.collect()
}

impl Watch {
    /// Reads a definition, without what it says about handlers. Gives with it what Consul takes without a
    /// word although it does not work (ruling M14-Q6).
    ///
    /// # Errors
    /// The texts of `events.md` §3.5. None shows a value but that of `type`.
    pub fn parse(mut params: Map<String, Value>) -> Result<(Self, Vec<String>), String> {
        let p = &mut params;
        let kind = text(p, "type")?;
        if kind.is_empty() {
            return Err("Watch type must be specified".to_owned());
        }
        let (datacenter, token) = (text(p, "datacenter")?, Secret::new(text(p, "token")?));
        let any_server = flag(p, "stale")?;
        let mut warnings = Vec::new();
        let what = match &*kind {
            "key" => {
                let key = needed(p, "key", "key")?;
                warnings.extend(check_key(&key).err().map(|e| e.to_string()));
                What::Key(key)
            }
            "keyprefix" => {
                let prefix = needed(p, "prefix", "prefix")?;
                warnings.extend(check_key(&prefix).err().map(|e| e.to_string()));
                What::KeyPrefix(prefix)
            }
            "services" => What::Services {
                filter: text(p, "filter")?,
            },
            "nodes" => What::Nodes {
                filter: text(p, "filter")?,
            },
            "service" => What::Service {
                service: needed(p, "service", "service")?,
                tags: tags(p)?,
                passing: flag(p, "passingonly")?,
                filter: text(p, "filter")?,
            },
            "checks" => {
                let of = match (text(p, "service")?, text(p, "state")?) {
                    (service, state) if service.is_empty() && state.is_empty() => Of::All,
                    (service, state) if state.is_empty() => Of::Service(service),
                    (service, state) if service.is_empty() => {
                        if !["any", "passing", "warning", "critical"].contains(&&*state) {
                            // unsu text
                            warnings.push(format!("no check is ever in the state {state:?}"));
                        }
                        Of::State(state)
                    }
                    _ => return Err("Cannot specify service and state".to_owned()),
                };
                What::Checks {
                    of,
                    filter: text(p, "filter")?,
                }
            }
            "event" => What::Event(text(p, "name")?),
            "agent_service" => What::AgentService(needed(p, "service_id", "service ID")?),
            _ => return Err(format!("Unsupported watch type: {kind}")),
        };
        if !params.is_empty() {
            let names: Vec<_> = params.keys().map(String::as_str).collect();
            return Err(format!("Invalid parameters: [{}]", names.join(" ")));
        }
        let filter = what.filter();
        if !filter.is_empty()
            && let Err(e) = kiyome_bexpr::parse(filter)
        {
            // shortcut: only the syntax. Whether its names exist is known where the types are, in the
            // servers; if that is to be said at the start, `unsu-server` has to offer it.
            // unsu text
            warnings.push(format!("the filter cannot be read: {e}"));
        }
        let watch = Self {
            what,
            datacenter,
            token,
            stale: any_server,
        };
        Ok((watch, warnings))
    }

    /// The type, as a definition and the log have it.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self.what {
            What::Key(_) => "key",
            What::KeyPrefix(_) => "keyprefix",
            What::Services { .. } => "services",
            What::Nodes { .. } => "nodes",
            What::Service { .. } => "service",
            What::Checks { .. } => "checks",
            What::Event(_) => "event",
            What::AgentService(_) => "agent_service",
        }
    }

    /// The path to ask for, with its query. `after` is the index, or the hash, of the last answer, which the
    /// next one is to differ from; empty for none.
    fn request(&self, after: &str) -> String {
        let segment = |text: &str| utf8_percent_encode(text, SEGMENT).to_string();
        let mut query = Vec::new();
        let path = match &self.what {
            What::Key(key) => format!("kv/{}", utf8_percent_encode(key, KEY)),
            What::KeyPrefix(prefix) => {
                query.push(("recurse", ""));
                format!("kv/{}", utf8_percent_encode(prefix, KEY))
            }
            What::Services { .. } => "catalog/services".to_owned(),
            What::Nodes { .. } => "catalog/nodes".to_owned(),
            What::Service {
                service,
                tags,
                passing,
                ..
            } => {
                query.extend(tags.iter().map(|tag| ("tag", tag.as_str())));
                query.extend(passing.then_some(("passing", "1")));
                format!("health/service/{}", segment(service))
            }
            What::Checks { of, .. } => match of {
                Of::All => "health/state/any".to_owned(),
                Of::State(state) => format!("health/state/{}", segment(state)),
                Of::Service(service) => format!("health/checks/{}", segment(service)),
            },
            What::Event(name) => {
                query.extend((!name.is_empty()).then_some(("name", name.as_str())));
                "event/list".to_owned()
            }
            What::AgentService(id) => format!("agent/service/{}", segment(id)),
        };
        let (dc, filter) = (self.datacenter.as_str(), self.what.filter());
        query.extend((!filter.is_empty()).then_some(("filter", filter)));
        query.extend((!dc.is_empty()).then_some(("dc", dc)));
        query.extend(self.stale.then_some(("stale", "")));
        let wait = format!("{}s", WAIT.as_secs());
        if !after.is_empty() {
            let is_hash = matches!(self.what, What::AgentService(_));
            query.push((if is_hash { "hash" } else { "index" }, after));
            query.push(("wait", &wait));
        }
        let pairs = query
            .iter()
            .map(|(name, v)| format!("{name}={}", segment(v)));
        let pairs: Vec<_> = pairs.collect();
        let sign = if pairs.is_empty() { "" } else { "?" };
        format!("/v1/{path}{sign}{}", pairs.join("&"))
    }

    /// What a handler gets for `answer` (`events.md` §3.1), and what is compared, if that is not the same.
    fn body(&self, answer: Option<&[u8]>) -> Result<(Vec<u8>, Option<Vec<u8>>), String> {
        let Some(answer) = answer else {
            return match self.what {
                What::Key(_) | What::KeyPrefix(_) => Ok((b"null\n".to_vec(), None)),
                _ => Err("Unexpected response code: 404 ()".to_owned()),
            };
        };
        let body = match self.what {
            What::Key(_) => line(&read::<Vec<Entry>>(answer)?.first())?,
            What::KeyPrefix(_) => line(&read::<Vec<Entry>>(answer)?)?,
            What::Services { .. } => {
                let mut services: BTreeMap<String, Option<Vec<String>>> = read(answer)?;
                let body = line(&services)?;
                // ruling: M14-Q14
                services
                    .values_mut()
                    .flatten()
                    .for_each(|t| t.sort_unstable());
                return Ok((body, Some(line(&services)?)));
            }
            What::Nodes { .. } => line(&read::<Vec<Node>>(answer)?)?,
            What::Service { .. } => line(&read::<Vec<Instance>>(answer)?)?,
            What::Checks { .. } => line(&read::<Vec<Check>>(answer)?)?,
            What::Event(_) => {
                let events: Vec<Event> = read(answer)?;
                // Without the ones that the agent has dropped since.
                return Ok((line(&events)?, Some(line(&events.last())?)));
            }
            // What a handler of Consul gets is not recorded: so the answer as it is.
            What::AgentService(_) => [answer.trim_ascii_end(), b"\n"].concat(),
        };
        Ok((body, None))
    }
}

impl What {
    fn filter(&self) -> &str {
        match self {
            Self::Services { filter }
            | Self::Nodes { filter }
            | Self::Service { filter, .. }
            | Self::Checks { filter, .. } => filter,
            Self::Key(_) | Self::KeyPrefix(_) | Self::Event(_) | Self::AgentService(_) => "",
        }
    }
}

impl Seen {
    /// The body on many lines, as `consul watch` prints it without a program.
    #[must_use]
    pub fn indented(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(2 * self.body.len());
        let (mut depth, mut in_text, mut is_escaped) = (0_usize, false, false);
        let mut bytes = self.body.iter().copied().peekable();
        let feed = |out: &mut Vec<u8>, depth| {
            out.push(b'\n');
            out.resize(out.len() + 4 * depth, b' ');
        };
        while let Some(b) = bytes.next() {
            if in_text {
                out.push(b);
                in_text = b != b'"' || is_escaped;
                is_escaped = b == b'\\' && !is_escaped;
                continue;
            }
            match b {
                b'{' | b'[' => {
                    out.push(b);
                    if let Some(end) = bytes.next_if(|b| matches!(b, b'}' | b']')) {
                        out.push(end);
                    } else {
                        depth += 1;
                        feed(&mut out, depth);
                    }
                }
                b'}' | b']' => {
                    depth = depth.saturating_sub(1);
                    feed(&mut out, depth);
                    out.push(b);
                }
                b',' => {
                    out.push(b);
                    feed(&mut out, depth);
                }
                b':' => out.extend_from_slice(b": "),
                b => {
                    out.push(b);
                    in_text = b == b'"';
                }
            }
        }
        out
    }
}

/// Takes the state out of `states`, for its handler. So the next one of events begins after it.
#[must_use]
pub fn take_state(states: &Sender<Option<Seen>>) -> Option<Seen> {
    let mut seen = None;
    states.send_if_modified(|state| {
        seen = state.take();
        false
    });
    seen
}

/// Follows `w` for ever: puts each new state into `states`, the first one always, and tells `failed` why a
/// question failed and after how long, or a little more, it asks again.
pub async fn follow(
    w: Watch,
    asks: Arc<dyn Asks>,
    env: Env,
    states: Sender<Option<Seen>>,
    failed: impl Fn(&str, Duration),
) {
    let hashes = RandomState::new();
    let (mut after, mut last, mut failures) = (String::new(), None, 0);
    // The last event of the state that was taken last, and of the one that is there.
    let (mut taken, mut newest) = (Last::default(), Last::default());
    loop {
        let begun = Instant::now();
        // The server adds up to a sixteenth of the wait (`http-api.md` §3.4.1).
        let limit = if after.is_empty() {
            ANSWER
        } else {
            WAIT + WAIT / 16 + BEYOND_WAIT
        };
        let asked = timeout(limit, asks.get(w.request(&after), &w.token)).await;
        // unsu text
        let asked = asked.unwrap_or_else(|_| Err("no answer in time".to_owned()));
        let read = asked.and_then(|answer| Ok((w.body(answer.body.as_deref())?, answer)));
        match read {
            Ok(((mut body, compared), answer)) => {
                failures = 0;
                // A lower one than before is right too: it is that of this answer. With 0 nobody would wait.
                after = match answer.hash {
                    Some(hash) => hash,
                    None => answer.index.max(1).to_string(),
                };
                let now = Some(hashes.hash_one(compared.as_ref().unwrap_or(&body)));
                if last != now {
                    last = now;
                    states.send_modify(|state| {
                        if matches!(w.what, What::Event(_)) {
                            if state.is_none() {
                                taken.clone_from(&newest);
                            }
                            (body, newest) = since(&taken, &body);
                        }
                        *state = Some(Seen {
                            index: answer.index,
                            body: body.into(),
                        });
                    });
                }
                sleep_until(begun + APART).await;
            }
            Err(why) => {
                let [first, more] = AGAIN;
                let wait = if failures == 0 { first } else { more };
                failures += 1;
                failed(&why, wait);
                // The servers may have another history when they are back.
                after.clear();
                let quarter = u64::try_from(wait.as_nanos() / 4).unwrap_or(u64::MAX);
                let more = below(&**env.rng(), quarter).unwrap_or_default();
                sleep(wait + Duration::from_nanos(more)).await;
            }
        }
    }
}

/// The ID and the `LTime` of an event: the sender of one may choose an ID that was used before.
type Last = (String, u64);

/// The events in `body` after `taken`, all if it is not there, and the last one (`events.md` §3.2).
fn since(taken: &Last, body: &[u8]) -> (Vec<u8>, Last) {
    let mut events: Vec<Event> = read(body).unwrap_or_default();
    let last = |e: &Event| (e.id.clone(), e.l_time);
    let newest = events.last().map(last).unwrap_or_default();
    let (id, l_time) = taken;
    // The first: a copy that somebody sends later makes events come again, and hides none.
    let old = events
        .iter()
        .position(|e| !id.is_empty() && e.id == *id && e.l_time == *l_time);
    events.drain(..old.map_or(0, |at| at + 1));
    (line(&events).unwrap_or_default(), newest)
}

fn read<T: DeserializeOwned>(answer: &[u8]) -> Result<T, String> {
    serde_json::from_slice(answer).map_err(|e| {
        // Not the text of serde: it shows what it found.
        let (line, column) = (e.line(), e.column());
        format!("the answer is not the JSON expected here (line {line}, column {column})")
    })
}

/// `value` as Go writes it, with a line feed.
fn line(value: &impl Serialize) -> Result<Vec<u8>, String> {
    // unsu text
    let json = serde_json::to_string(value);
    let json = json.map_err(|e| format!("the JSON cannot be written: {e}"))?;
    Ok((go_escapes(json) + "\n").into_bytes())
}

// What a handler gets is not what the HTTP API says: other fields, and another order, as in the whole bodies
// of `fixtures/server/m14/logs/f1watch-1.txt`.

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Entry {
    key: String,
    create_index: u64,
    modify_index: u64,
    lock_index: u64,
    flags: u64,
    value: Option<String>,
    session: String,
}

type Texts = Option<BTreeMap<String, String>>;

/// Fields that are in no recording with a value: they stand at the end, if they are not zero.
type More = Map<String, Value>;

fn not_zero<S: Serializer>(more: &More, to: S) -> Result<S::Ok, S::Error> {
    let is_zero = |v: &Value| match v {
        Value::Null => true,
        Value::Bool(v) => !v,
        Value::Number(v) => v.as_f64() == Some(0.0),
        Value::String(v) => v.is_empty(),
        Value::Array(v) => v.is_empty(),
        Value::Object(v) => v.is_empty(),
    };
    to.collect_map(more.iter().filter(|(_, v)| !is_zero(v)))
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
#[expect(clippy::struct_field_names, reason = "the names of the API")]
struct Node {
    #[serde(rename = "ID")]
    id: String,
    node: String,
    address: String,
    datacenter: String,
    tagged_addresses: Texts,
    meta: Texts,
    create_index: u64,
    modify_index: u64,
    #[serde(flatten, serialize_with = "not_zero")]
    more: More,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Instance {
    node: Node,
    service: Service,
    checks: Option<Vec<Check>>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
#[expect(clippy::struct_field_names, reason = "the names of the API")]
struct Service {
    #[serde(rename = "ID")]
    id: String,
    service: String,
    tags: Option<Vec<String>>,
    meta: Texts,
    port: i64,
    address: String,
    weights: Weights,
    enable_tag_override: bool,
    create_index: u64,
    modify_index: u64,
    proxy: Proxy,
    connect: Map<String, Value>,
    #[serde(flatten, serialize_with = "not_zero")]
    more: More,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Weights {
    passing: i64,
    warning: i64,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Proxy {
    mesh_gateway: Map<String, Value>,
    expose: Map<String, Value>,
    #[serde(flatten, serialize_with = "not_zero")]
    more: More,
}

/// The fields of `api.HealthCheck` in `docs/protocol/schema`.
#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
#[expect(clippy::struct_field_names, reason = "the names of the API")]
struct Check {
    node: String,
    #[serde(rename = "CheckID")]
    check_id: String,
    name: String,
    status: String,
    notes: String,
    output: String,
    #[serde(rename = "ServiceID")]
    service_id: String,
    service_name: String,
    service_tags: Option<Vec<String>>,
    r#type: String,
    exposed_port: i64,
    definition: Definition,
    create_index: u64,
    modify_index: u64,
}

/// `api.HealthCheckDefinition` there.
#[derive(Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Definition {
    interval: String,
    timeout: String,
    deregister_critical_service_after: String,
    #[serde(rename = "HTTP")]
    http: String,
    header: Option<BTreeMap<String, Vec<String>>>,
    method: String,
    body: String,
    #[serde(rename = "TLSServerName")]
    tls_server_name: String,
    #[serde(rename = "TLSSkipVerify")]
    tls_skip_verify: bool,
    #[serde(rename = "TCP")]
    tcp: String,
    #[serde(rename = "TCPUseTLS")]
    tcp_use_tls: bool,
    #[serde(rename = "UDP")]
    udp: String,
    #[serde(rename = "GRPC")]
    grpc: String,
    #[serde(rename = "OSService")]
    os_service: String,
    #[serde(rename = "GRPCUseTLS")]
    grpc_use_tls: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    session_name: String,
}

impl Default for Definition {
    fn default() -> Self {
        let zero = || "0s".to_owned();
        Self {
            interval: zero(),
            timeout: zero(),
            deregister_critical_service_after: zero(),
            http: String::new(),
            header: None,
            method: String::new(),
            body: String::new(),
            tls_server_name: String::new(),
            tls_skip_verify: false,
            tcp: String::new(),
            tcp_use_tls: false,
            udp: String::new(),
            grpc: String::new(),
            os_service: String::new(),
            grpc_use_tls: false,
            session_name: String::new(),
        }
    }
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Event {
    #[serde(rename = "ID")]
    id: String,
    name: String,
    payload: Option<String>,
    node_filter: String,
    service_filter: String,
    tag_filter: String,
    version: i64,
    #[serde(rename = "LTime")]
    l_time: u64,
}

#[cfg(test)]
mod tests;
