//! The requests of a client agent to its servers (rulings M9-Q4, Q5).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_rpc::{BoxIo, CallError, HeldReply, Net, ReadError};
use tokio::io::AsyncRead;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use unsu_config::{Config, RpcTls};
use unsu_rpc::{
    Class, FORWARDED, FULL, FULL_FOR_ADDRESS, FULL_OF_BYTES, LEADER_LOST, Method, NO_LEADER,
    NO_PATH, NO_ROOM, NO_SERVERS, Request, STOPPED, TIMED_OUT,
};
use unsu_server::{
    Archive, BLOCKING_REPLY_BUDGET, Forward, RPC_GRPC, RawReply, SNAPSHOT_BYTE, Snapshots,
    forwarder, least_wait, longest_wait, request_body, transfer_over,
};
use unsu_structs::{KeyRequest, SnapshotRequest, SnapshotResponse};
use unsu_telemetry::metrics;

use crate::cache::Meta;
use crate::dial::Dialler;
use crate::look::{ANSWER, Contact, LOOK, Look, Other, Sight};
use crate::servers::{Group, News, Servers};

/// `agent.md` §7.1: what a client agent that knows no server answers to a leadership transfer.
pub const NO_ADDRESSES: &str = "resolver error: resolver produced no addresses";

/// Why a request to a server that is gone from the pool was given up.
// unsu text
pub(crate) const GONE: &str = "the server is gone from the pool";

/// After the error of a write that a server may have got.
// unsu text
const MAYBE_DONE: &str = "; the write may have been done";

/// The bytes that the replies to what the cache follows may hold together while they are read, which
/// takes twice their size. They can all change at once, and are not to take the room of the replies that
/// programs wait for (unsu value).
// ruling: M12-Q19
const FOLLOWED_REPLY_BUDGET: usize = 64 << 20;

/// The key that a look asks for. Its value, if somebody has one, is read and dropped.
// unsu text
const LOOKED_AT: &str = "unsu";

/// A request without fields.
const NO_FIELDS: &[u8] = &[0x80];

/// How long the search waits once it has tried every server (unsu value).
const ROUND: Duration = Duration::from_millis(250);

/// How long a server may take for a keyring operation (unsu value): in pools of 10 members and more where one
/// is silent, 16 s to list the keys, then 16 s and 6.4 s to change them. Not for a wait behind other slow ones: a
/// change whose turn has not come by then does not begin.
const KEYRING: Duration = Duration::from_secs(60);

/// The way of a client agent to its servers. Clones share it.
#[derive(Clone)]
pub struct Client(Arc<Inner>);

struct Inner {
    cfg: Arc<Config>,
    servers: Arc<Servers>,
    sessions: Mutex<Sessions>,
    /// For a server without sessions.
    connect: Box<dyn Fn() -> AtServer + Send + Sync>,
    snapshots: Snapshots,
    looks: Mutex<Looks>,
}

/// What the looks at all servers saw.
#[derive(Default)]
struct Looks {
    /// The last one that was good.
    good: Option<Instant>,
    /// Since when none was.
    since: Option<Instant>,
    /// When the last one ended.
    last: Option<Instant>,
}

/// The sessions to one server.
pub(crate) struct AtServer {
    /// For calls: a connection for plain ones and one for blocking ones, or more of these.
    forward: Box<dyn Forward>,
    /// For the blocking calls of [`Client::call_once`], and for the looks: they see what is wrong with the
    /// connection of these, which is one alone but for 256 calls.
    pub(crate) follow: Box<dyn Forward>,
    look: Mutex<Weak<Look>>,
}

/// Those to every server that has some. Calls that wait stay at a server when the agent asks another one,
/// and are still there when it comes back: it then has no second set of connections (ruling M12-Q21).
#[derive(Default)]
struct Sessions {
    /// To the server that calls go to.
    now: Option<Arc<AtServer>>,
    all: HashMap<String, Weak<AtServer>>,
}

/// A plain request to the server `addr` since an instant, until its end is known. If the caller
/// drops it unanswered after more than the hold, which a server may need to find a leader, the next
/// request goes to another server: a caller with a shorter patience than [`Client::call`] would ask
/// a server that never answers again and again.
struct Asked<'a> {
    client: &'a Client,
    addr: &'a str,
    at: &'a Arc<AtServer>,
    since: Option<Instant>,
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        if self
            .since
            .is_some_and(|at| at.elapsed() > self.client.hold())
        {
            self.client.0.servers.failed(self.addr);
            self.client.forget(self.addr, Some(self.at));
        }
    }
}

/// Is told from when on the last answer may be wrong while a call is out, and `None` once it is right
/// again. The second says whether the server itself said since when, and the answer is its own: else a time
/// that is known already counts.
type Tell = dyn Fn(Option<Instant>, bool) + Send + Sync;

/// What whoever follows a server by [`Client::call_once`] knows of it.
pub(crate) struct Followed {
    group: Option<Group>,
    /// At the server of the last call.
    look: Option<Arc<Look>>,
    /// The server that gave the last answer.
    pub(crate) from: String,
    /// The answer before was of another server.
    pub(crate) has_moved: bool,
    /// From when on that may be wrong, as a call was lost.
    pub(crate) lost: Option<Instant>,
    tell: Box<Tell>,
}

impl Followed {
    pub(crate) fn new(tell: impl Fn(Option<Instant>, bool) + Send + Sync + 'static) -> Self {
        Self {
            group: None,
            look: None,
            from: String::new(),
            has_moved: false,
            lost: None,
            tell: Box::new(tell),
        }
    }

    /// From when on the last answer may be wrong, which itself says `said`. A server of Consul answers a
    /// blocking call with the contact that it had when that came, so the looks know better since when, and
    /// one that says that it has a leader may not have yet what it missed.
    pub(crate) fn out(&self, said: Option<Instant>) -> Option<Instant> {
        let Some(look) = &self.look else {
            return said;
        };
        let is_told = look
            .sight
            .borrow()
            .as_ref()
            .is_some_and(|sight| sight.is_told);
        // A look that may not read does not learn since when, but the answer says it (rpc.md §9.23).
        let older = |out: Instant| said.filter(|_| !is_told).map_or(out, |said| said.min(out));
        look.out().map(older).or(said)
    }

    /// The server says that it has a leader.
    pub(crate) fn leads(&self) {
        if let Some(look) = &self.look {
            look.again();
        }
    }

    /// A call to `addr` since `asked_at` has an answer, or none; then it had `waited` for one.
    fn ended(&mut self, has_answer: bool, addr: &str, asked_at: Instant, waited: bool) {
        if has_answer {
            self.lost = None;
            self.has_moved = self.from != addr;
            addr.clone_into(&mut self.from);
        } else {
            // Nobody knows when the server fell silent.
            let good = self.look.take().and_then(|look| look.good());
            self.lost = waited.then(|| good.unwrap_or(asked_at));
        }
    }

    /// Tells what the looks see, and ends once the call of `followed` is to be given up. Only one that `waits`
    /// knows that the last answer is right as long as the server is: another one brings what is right now.
    async fn watch(followed: Option<&Self>, addr: &str, waits: bool) -> &'static str {
        let Some((this, look)) = followed.and_then(|this| Some((this, this.look.as_ref()?))) else {
            return std::future::pending().await;
        };
        let mut sights = look.sight.clone();
        sights.mark_unchanged();
        let is_own = waits && this.from == addr;
        let is_sure = |sight: Option<&Sight>| is_own && sight.is_some_and(|s| s.is_told);
        if let Some(out) = this.out(None) {
            (this.tell)(Some(out), is_sure(look.sight.borrow().as_ref()));
        }
        // The task of the looks is there as long as `look`.
        while sights.changed().await.is_ok() {
            let sight = sights.borrow_and_update().clone();
            let Some(sight) = sight else {
                continue;
            };
            if waits || sight.out().is_some() {
                (this.tell)(sight.out(), is_sure(Some(&sight)));
            }
            // unsu texts
            if matches!(sight.other, Other::Leads(_)) {
                return LEADS_ELSEWHERE;
            }
            if sight.is_silent {
                return "the server does not answer";
            }
        }
        std::future::pending().await
    }
}

/// Why streams and calls leave a server that answers.
// unsu text
pub(crate) const LEADS_ELSEWHERE: &str = "the server knows no leader, and another one does";

/// What became of a request to one server.
enum Lost {
    /// It was never sent.
    Unsent(String),
    /// It may have arrived.
    Sent(String),
}

/// What a server says that could not answer: it found no leader or lost it, or it was full (rulings
/// M12-Q18, Q20). Those of Consul are recorded.
const NO_ANSWER: [&str; 11] = [
    NO_PATH,
    NO_SERVERS,
    STOPPED,
    TIMED_OUT,
    NO_ROOM,
    FULL_FOR_ADDRESS,
    FULL,
    FULL_OF_BYTES,
    // agent.md §7.2
    "EOF",
    "i/o deadline reached",
    // rpc.md §9.3
    "Raft leader not found in server lookup mapping",
];
const NO_ANSWER_BEFORE: [&str; 3] = [
    // `LEAVING` too
    NO_LEADER,
    LEADER_LOST,
    // agent.md §7.2, rpc.md §9.3
    "rpc error getting client: ",
];

/// Why a request has no answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failed {
    /// For the client.
    pub text: String,
    /// No server answered it, or none that could: an earlier answer may still be right. Whatever else
    /// a server says is its answer now, and an earlier one is no longer (ruling M12-Q18).
    pub lost: bool,
    /// The server answered, but this agent had no room for that beside other replies.
    pub(crate) no_room: bool,
}

impl Failed {
    pub(crate) fn lost(text: String) -> Self {
        Self {
            text,
            lost: true,
            no_room: false,
        }
    }
}

impl Failed {
    /// Whether whoever asked may not read, which counts for every read of the same (ruling M12-Q20).
    pub(crate) fn denied(&self) -> bool {
        // Consul puts more before the second one (`snapshot.md`).
        ["Permission denied", "ACL not found"]
            .iter()
            .any(|denied| self.text.contains(denied))
    }
}

impl From<Failed> for String {
    fn from(e: Failed) -> Self {
        e.text
    }
}

/// For the text of a server.
impl From<String> for Failed {
    fn from(text: String) -> Self {
        let bare = text.trim_start_matches(FORWARDED);
        let lost =
            NO_ANSWER.contains(&bare) || NO_ANSWER_BEFORE.iter().any(|b| bare.starts_with(b));
        Self {
            text,
            lost,
            no_room: false,
        }
    }
}

impl Inner {
    fn looks(&self) -> MutexGuard<'_, Looks> {
        self.looks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn sessions(&self) -> MutexGuard<'_, Sessions> {
        self.sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn at(&self, sessions: &mut Sessions, addr: &str) -> Arc<AtServer> {
        if let Some(at) = sessions.all.get(addr).and_then(Weak::upgrade) {
            return at;
        }
        sessions.all.retain(|_, at| at.strong_count() > 0);
        let at = Arc::new((self.connect)());
        sessions.all.insert(addr.to_owned(), Arc::downgrade(&at));
        at
    }

    /// Calls go to `addr` from now on. The sessions to the server before end with their last call.
    fn go_to(&self, addr: &str) -> Arc<AtServer> {
        let mut sessions = self.sessions();
        let at = self.at(&mut sessions, addr);
        sessions.now = Some(Arc::clone(&at));
        at
    }
}

impl Client {
    pub(crate) fn new<N: Net>(
        net: N,
        cfg: Arc<Config>,
        tls: Option<RpcTls>,
        servers: Arc<Servers>,
    ) -> Self {
        // Below the bound of the pools, so that an error is always the dialler's.
        let within = cfg.limits.rpc_handshake_timeout.mul_f64(0.9);
        let dialler = Dialler::new(net, tls, within);
        let budgets = [BLOCKING_REPLY_BUDGET, FOLLOWED_REPLY_BUDGET];
        let [calls, followed] = budgets.map(|bytes| Arc::new(Semaphore::new(bytes)));
        let of = Arc::clone(&cfg);
        let connect = move || {
            // The dialler does the TLS.
            let sessions = |budget| Box::new(forwarder(dialler.clone(), &of, None, budget));
            AtServer {
                forward: sessions(Arc::clone(&calls)),
                follow: sessions(Arc::clone(&followed)),
                look: Mutex::default(),
            }
        };
        Self(Arc::new(Inner {
            cfg,
            servers,
            sessions: Mutex::default(),
            connect: Box::new(connect),
            snapshots: Snapshots::default(),
            looks: Mutex::default(),
        }))
    }

    /// The sessions to the server `addr`, for as long as somebody has them.
    pub(crate) fn at(&self, addr: &str) -> Arc<AtServer> {
        self.0.at(&mut self.0.sessions(), addr)
    }

    /// Test hook: a client of the servers at `addrs`, in this order, without a pool.
    #[doc(hidden)]
    #[must_use]
    pub fn of<N: Net>(net: N, cfg: Arc<Config>, addrs: Vec<String>) -> Self {
        Self::new(net, cfg, None, Arc::new(Servers::fixed(addrs)))
    }

    /// Test hook: the server that is asked now.
    #[doc(hidden)]
    #[must_use]
    pub fn server(&self) -> Option<String> {
        self.0.servers.current()
    }

    /// Whether `addr` is a server to ask.
    pub(crate) fn knows(&self, addr: &str) -> bool {
        self.0.servers.knows(addr)
    }

    /// Since when no server in use was good.
    pub(crate) fn lost(&self) -> Option<Instant> {
        let looks = self.0.looks();
        // Without a user nobody looks, and then nobody knows.
        let is_old = looks.last.is_some_and(|last| last.elapsed() > LOOK * 2);
        looks.since.filter(|_| !is_old)
    }

    /// A server in use may be wrong from `out` on, or is good.
    pub(crate) fn looked(&self, out: Option<Instant>) {
        let (lost, now) = (self.lost(), Instant::now());
        let mut looks = self.0.looks();
        looks.last = Some(now);
        if let Some(out) = out {
            // Another one can have been good since then.
            looks.since = lost.or(looks.good.max(Some(out)));
        } else {
            (looks.good, looks.since) = (Some(now), None);
        }
    }

    /// The looks at the server `addr`.
    pub(crate) fn look(&self, addr: &str) -> Arc<Look> {
        self.look_at(addr, &self.at(addr))
    }

    fn look_at(&self, addr: &str, at: &Arc<AtServer>) -> Arc<Look> {
        let mut look = at.look.lock().unwrap_or_else(PoisonError::into_inner);
        look.upgrade().unwrap_or_else(|| {
            let new = Look::start(self.clone(), addr, Arc::clone(at));
            *look = Arc::downgrade(&new);
            new
        })
    }

    /// The server after `addr`, in the order in which they are asked.
    pub(crate) fn after(&self, addr: &str) -> Option<String> {
        self.0.servers.after(addr)
    }

    /// Ends once `addr` is gone from the pool.
    pub(crate) async fn gone(&self, addr: &str) {
        self.0.servers.gone(addr).await;
    }

    /// A new connection of the type `byte` to the server `addr`.
    pub(crate) async fn dial_to(&self, addr: &str, byte: u8) -> io::Result<BoxIo> {
        self.at(addr).forward.dial(addr, byte).await
    }

    /// What the server `addr` says of its leader, by a stale read of a key that nobody has.
    pub(crate) async fn contact(&self, addr: &str, at: &AtServer) -> Contact {
        let of_key = Request::KvsGet(Box::new(KeyRequest {
            key: LOOKED_AT.to_owned(),
            datacenter: self.0.cfg.datacenter.clone(),
            allow_stale: true,
            ..KeyRequest::default()
        }));
        let Ok(body) = of_key.encode() else {
            return Contact::Nothing;
        };
        let sent = AtomicBool::new(false);
        let asked = async {
            match at.follow.call(addr, "KVS.Get", &body, true, &sent).await {
                // Who may not read a key is told who leads (rpc.md §9.3): a text, empty without one.
                Err(CallError::Remote(e)) if !Failed::from(e.clone()).lost => {
                    let leader = at
                        .follow
                        .call(addr, "Status.Leader", NO_FIELDS, true, &sent)
                        .await?;
                    let leader = kiyome_codec::from_slice::<String>(&leader);
                    Ok(if leader.is_ok_and(|leader| !leader.is_empty()) {
                        Contact::Leader(Duration::ZERO)
                    } else {
                        Contact::Nothing
                    })
                }
                answer => answer.map(|reply| {
                    let meta = kiyome_codec::from_slice_with::<Meta>(&reply, Options::consul());
                    meta.map_or(Contact::Nothing, |meta| match meta.contact() {
                        contact if meta.known_leader => Contact::Leader(contact),
                        _ if meta.is_unsure() => Contact::Nothing,
                        contact => Contact::Without(contact),
                    })
                }),
            }
        };
        match timeout(ANSWER, asked).await {
            Ok(Ok(said)) => said,
            Ok(Err(CallError::Remote(_) | CallError::Read(_))) => Contact::Nothing,
            Ok(Err(_)) | Err(_) => Contact::Silent,
        }
    }

    /// The first other server than `addr` to say that it has a leader. Calls go there if they went to `addr`.
    pub(crate) async fn other_leader(&self, addr: &str) -> Option<String> {
        let mut asked = JoinSet::new();
        for other in self.0.servers.all().into_iter().filter(|s| s != addr) {
            let client = self.clone();
            asked.spawn(async move {
                let said = client.contact(&other, &client.at(&other)).await;
                matches!(said, Contact::Leader(_)).then_some(other)
            });
        }
        while let Some(said) = asked.join_next().await {
            if let Ok(Some(other)) = said {
                self.0.servers.prefer(addr, &other);
                return Some(other);
            }
        }
        None
    }

    /// Only `servers` are there from now on.
    #[cfg(test)]
    pub(crate) fn known(&self, servers: &[&str]) {
        let servers = servers.iter().map(|&s| s.to_owned()).collect();
        let rng = kiyome_testkit::SeededRng::new(1);
        self.0.servers.set(servers, None, &rng);
    }

    /// The next calls go to `other`; those that wait at `addr` stay.
    #[cfg(test)]
    pub(crate) fn prefer(&self, addr: &str, other: &str) {
        self.0.servers.prefer(addr, other);
    }

    /// Draws the server to ask anew, as an agent does.
    #[cfg(test)]
    pub(crate) async fn redraw_often(&self, env: &kiyome_core::Env) {
        self.0.servers.redraw_often(env).await;
    }

    /// Closes the connections to `addr`. With `failed` only if they are still those: another call that
    /// failed there may already have new ones, on which others wait.
    fn forget(&self, addr: &str, failed: Option<&Arc<AtServer>>) {
        let mut sessions = self.0.sessions();
        let Some(at) = sessions.all.get(addr).and_then(Weak::upgrade) else {
            return;
        };
        if failed.is_some_and(|failed| !Arc::ptr_eq(failed, &at)) {
            return;
        }
        sessions.all.remove(addr);
        sessions.now.take_if(|now| Arc::ptr_eq(now, &at));
        drop(sessions);
        // What follows there stays, with the looks at its own connection, until these see that it is broken.
        at.forward.forget(addr);
    }

    fn hold(&self) -> Duration {
        self.0.cfg.performance.rpc_hold_timeout
    }

    /// Has a server answer `request`. A server that cannot be reached is followed by the next one,
    /// for at most `performance.rpc_hold_timeout`. One that is lost after it got the request too, but
    /// only for a read: a write may have been done (ruling M9-Q5). A request that waited for a free
    /// stream until its server was given up has the hold once more, so a plain one that was never sent
    /// ends after about eight holds at the latest. One that gossip marks as failed or
    /// left is lost at once.
    ///
    /// # Errors
    /// The error text of the server after the prefix of `rpc.md` §9.4, or why none answered;
    /// [`NO_SERVERS`] at once if there is none; [`unsu_server::REQUEST_TOO_LARGE`] and
    /// [`unsu_server::TOO_MANY_VALUES`].
    pub async fn call(&self, request: Request) -> Result<RawReply, String> {
        self.ask(request).await.map_err(|e| e.text)
    }

    /// As [`Client::call`].
    ///
    /// # Errors
    /// As [`Client::call`].
    pub(crate) async fn ask(&self, request: Request) -> Result<RawReply, Failed> {
        self.search_call(request, None, false).await
    }

    /// As [`Client::call`] at one server only, so an error comes when it is lost.
    ///
    /// # Errors
    /// As [`Client::call`].
    pub(crate) async fn call_once(
        &self,
        request: Request,
        followed: &mut Followed,
    ) -> Result<RawReply, Failed> {
        self.search_call(request, Some(followed), true).await
    }

    /// As [`Client::call`], for who then follows the server that answers.
    ///
    /// # Errors
    /// As [`Client::call`].
    pub(crate) async fn call_first(
        &self,
        request: Request,
        followed: &mut Followed,
    ) -> Result<RawReply, Failed> {
        self.search_call(request, Some(followed), false).await
    }

    /// A look at whether there are other servers to ask.
    pub(crate) fn news(&self) -> News {
        self.0.servers.news()
    }

    async fn search_call(
        &self,
        mut request: Request,
        mut followed: Option<&mut Followed>,
        once: bool,
    ) -> Result<RawReply, Failed> {
        metrics::count("client.rpc");
        self.name_datacenter(&mut request);
        let method = request.method();
        let (mut request, mut body) = request_body(request)?;
        let of_keyring = method == Method::InternalKeyringOperation;
        // All but the list changes something too, so one server does it, and only once. A second one
        // would send an event once more.
        let changes_keys =
            matches!(&request, Request::InternalKeyringOperation(r) if r.0.operation != "list");
        let write =
            method.class() == Class::Write || changes_keys || method == Method::InternalEventFire;
        let mut blocking = request.read_options().filter(|o| o.min_query_index > 0);
        // When the wait of a blocking read ends.
        let ends = blocking.map(|o| Instant::now() + least_wait(o.max_query_time));
        let mut search = self.search();
        // The group of the server asked before, if it was known.
        let mut before = followed.as_ref().and_then(|f| f.group.clone());
        loop {
            let (addr, group) = search.next().await.map_err(Failed::lost)?;
            if blocking.is_some() && group.is_some() && before.is_some() && group != before {
                // Another cluster counts its own indexes (ruling M9-Q3).
                blocking = None;
                request.set_min_query_index(0);
                body = request.encode().map_err(|e| e.text)?;
            }
            before = group.or(before);
            // The hold of the server, that of a leader it asks (ruling M4c-Q82), and the wait.
            let wait = match blocking {
                Some(o) => longest_wait(o.max_query_time),
                None if of_keyring => KEYRING,
                None => self.hold(),
            };
            let until = Instant::now() + self.hold() * 2 + wait;
            let follows = followed.is_some() && blocking.is_some();
            let at = self.0.go_to(&addr);
            let asked_at = Instant::now();
            if let Some(followed) = &mut followed {
                followed.group.clone_from(&before);
                followed.look = Some(self.look_at(&addr, &at));
            }
            let forward = if follows { &at.follow } else { &at.forward };
            let name = method.name();
            let sent = AtomicBool::new(false);
            let call = forward.call(&addr, name, &body, blocking.is_some(), &sent);
            let answer = async {
                timeout_at(until, call)
                    .await
                    .unwrap_or(Err(CallError::Timeout))
            };
            let mut asked = Asked {
                client: self,
                addr: &addr,
                at: &at,
                since: blocking.is_none().then(Instant::now),
            };
            let mut waited = false;
            let answer = tokio::select! {
                answer = answer => answer,
                () = self.0.servers.gone(&addr) => {
                    waited = true;
                    Err(CallError::Io(io::Error::other(GONE)))
                }
                why = Followed::watch(followed.as_deref(), &addr, follows) => {
                    waited = true;
                    Err(CallError::Io(io::Error::other(why)))
                }
            };
            asked.since = None;
            let sent = sent.load(Ordering::Acquire);
            waited |= matches!(answer, Err(CallError::Timeout));
            let answer = sorted(answer, sent, write)?;
            if let Some(followed) = &mut followed {
                followed.ended(answer.is_ok(), &addr, asked_at, waited);
            }
            let lost = match answer {
                // Another cluster did it, or nobody can tell (ruling M9-Q3).
                Ok(_) if write && !self.0.servers.is_ours(&addr, until).await => {
                    return Err(Failed::lost(format!("{FORWARDED}{GONE}{MAYBE_DONE}")));
                }
                Ok(reply) => return Ok(RawReply::new(method, reply.into_charged())),
                Err(lost) => lost,
            };
            self.forget(&addr, Some(&at));
            if waited && !sent && !search.waited {
                // The wait took the time of the search. Once, so that the call has an end.
                search.waited = true;
                search.until = Instant::now() + self.hold();
            }
            search.lost(&addr, lost, write).map_err(Failed::lost)?;
            if let Some(lost) = search.last.take_if(|_| once) {
                return Err(Failed::lost(lost));
            }
            if let (Some(ends), Some(options)) = (ends, &mut blocking) {
                // As a follower that finds another leader (ruling M5-Q41): only the rest of the wait,
                // at least 1, as 0 would be the default (rpc.md §9.5).
                let rest = ends.saturating_duration_since(Instant::now()).as_nanos();
                options.max_query_time = i64::try_from(rest).unwrap_or(i64::MAX).max(1);
                request.set_max_query_time(options.max_query_time);
                body = request.encode().map_err(|e| e.text)?;
            }
        }
    }

    /// Names the datacenter of this agent in what a server stores: one of Consul's keeps an empty one
    /// (`rpc.md` §9.16), and shows it.
    fn name_datacenter(&self, request: &mut Request) {
        let dc = &self.0.cfg.datacenter;
        match request {
            Request::CatalogRegister(r) if r.datacenter.is_empty() => r.datacenter.clone_from(dc),
            Request::TxnApply(r) => {
                let nodes = r.ops.iter_mut().flatten().filter_map(|op| op.node.as_mut());
                for op in nodes.filter(|op| op.node.datacenter.is_empty()) {
                    op.node.datacenter.clone_from(dc);
                }
            }
            _ => {}
        }
    }

    fn search(&self) -> Search<'_> {
        Search {
            client: self,
            until: Instant::now() + self.hold(),
            unsent: 0,
            sent: 0,
            waited: false,
            last: None,
        }
    }

    /// A new connection of the type `byte` to a server, and the server.
    async fn dial(&self, search: &mut Search<'_>, byte: u8) -> Result<(BoxIo, String), String> {
        loop {
            let (addr, _) = search.next().await?;
            match self.dial_to(&addr, byte).await {
                Ok(io) => return Ok((io, addr)),
                Err(e) => search.lost(&addr, Lost::Unsent(e.to_string()), false)?,
            }
        }
    }

    /// Moves the leadership to the server with the node ID `id`, or to any (`rpc.md` §9.14). Sent
    /// once.
    ///
    /// # Errors
    /// The error text of the server, or why none answered; [`NO_ADDRESSES`] if there is none.
    pub async fn transfer_leadership(&self, id: Option<&str>) -> Result<(), String> {
        let mut search = self.search();
        let dialled = self.dial(&mut search, RPC_GRPC).await;
        let (io, addr) = dialled.map_err(|e| {
            if e == NO_SERVERS {
                NO_ADDRESSES.to_owned()
            } else {
                e
            }
        })?;
        // A follower waits for its leader, then for the transfer, and `rpc_client_timeout` on top.
        let within = self.hold() * 2 + self.0.cfg.limits.rpc_client_timeout * 2;
        let answer = timeout(within, transfer_over(io, id)).await;
        // unsu text
        let answer = answer.unwrap_or_else(|_| Err("no reply within the timeout".to_owned()));
        answer.unwrap_or_else(|e| {
            self.0.servers.failed(&addr);
            Err(format!("{FORWARDED}{e}"))
        })
    }

    /// Saves the state of the leader, or with `allow_stale` that of the server asked (`rpc.md`
    /// §9.11). The archive ends in an error if it is cut.
    ///
    /// # Errors
    /// The error text of the server, or why none answered.
    pub async fn save_snapshot(
        &self,
        request: SnapshotRequest,
    ) -> Result<(SnapshotResponse, Archive), String> {
        let request = self.at_home(request);
        let mut search = self.search();
        loop {
            // Taken again for each server: its answer keeps it until the archive is through.
            let slot = self.0.snapshots.slot(false)?;
            let (io, addr) = self.dial(&mut search, SNAPSHOT_BYTE).await?;
            let saved = tokio::select! {
                saved = slot.save(io, request.clone(), &self.0.cfg) => saved,
                () = self.0.servers.gone(&addr) => Err(GONE.to_owned()),
            };
            match saved {
                Ok(answer) => return answer,
                Err(e) => search.lost(&addr, Lost::Sent(e), false)?,
            }
        }
    }

    /// `request` with the datacenter of this agent if it names none: Consul's servers refuse a header
    /// without one, other than an RPC (`rpc.md` §6).
    fn at_home(&self, mut request: SnapshotRequest) -> SnapshotRequest {
        if request.datacenter.is_empty() {
            request.datacenter.clone_from(&self.0.cfg.datacenter);
        }
        request
    }

    /// Replaces the state of all servers with `archive`, which is read to its end first. Sent once.
    ///
    /// # Errors
    /// The error of the reader or of the server, or why none answered.
    pub async fn restore_snapshot(
        &self,
        request: SnapshotRequest,
        archive: impl AsyncRead + Send + Unpin + 'static,
    ) -> Result<(), String> {
        let request = self.at_home(request);
        if self.0.servers.len() == 0 {
            return Err(NO_SERVERS.to_owned());
        }
        let slot = self.0.snapshots.slot(true)?;
        let archive = slot.read(archive, &self.0.cfg).await?;
        let mut search = self.search();
        let (io, addr) = self.dial(&mut search, SNAPSHOT_BYTE).await?;
        let lost = || Err(format!("{FORWARDED}{GONE}{MAYBE_DONE}"));
        tokio::select! {
            restored = slot.restore(io, request, archive, &self.0.cfg) => restored?,
            () = self.0.servers.gone(&addr) => return lost(),
        }
        // As for any other write.
        if self
            .0
            .servers
            .is_ours(&addr, Instant::now() + self.hold())
            .await
        {
            Ok(())
        } else {
            lost()
        }
    }

    /// Ends once this agent knows a server.
    pub(crate) async fn found(&self) {
        self.0.servers.found().await;
    }

    /// Closes the connection to each server that is gone from the pool, also one without a call under
    /// way: if the server comes back it could be dead, and a write on it lost.
    pub(crate) async fn close_gone(self, stop: CancellationToken) {
        let close = |addr: &str| self.forget(addr, None);
        stop.run_until_cancelled(self.0.servers.each_gone(close))
            .await;
    }

    /// The group `consul` of `Stats` in `/v1/agent/self` (`http-api.md` §7.6).
    #[must_use]
    pub fn stats(&self) -> BTreeMap<&'static str, BTreeMap<&'static str, String>> {
        let consul = BTreeMap::from([
            ("acl", "disabled".to_owned()),
            ("known_servers", self.0.servers.len().to_string()),
            ("server", "false".to_owned()),
        ]);
        BTreeMap::from([("consul", consul)])
    }
}

/// The reply, or whether the next server may be asked, which gets also a `write` that was not `sent`.
///
/// # Errors
/// The server's answer, or a reply that another server would give as well.
fn sorted(
    answer: Result<HeldReply, CallError>,
    sent: bool,
    write: bool,
) -> Result<Result<HeldReply, Lost>, Failed> {
    match answer {
        Ok(reply) => Ok(Ok(reply)),
        Err(e @ (CallError::Io(_) | CallError::Timeout)) => {
            let why = e.to_string();
            Ok(Err(if sent {
                Lost::Sent(why)
            } else {
                Lost::Unsent(why)
            }))
        }
        // rpc.md §9.4: once more than the server.
        Err(e @ CallError::Remote(_)) => Err(format!("{FORWARDED}{e}").into()),
        // A reply that cannot be read. One that broke off, or that this agent had no room for, says
        // nothing about an earlier one (ruling M12-Q19).
        Err(e) => {
            let no_room = matches!(e, CallError::Read(ReadError::OverBudget));
            let broke_off = matches!(e, CallError::Read(ReadError::Truncated | ReadError::Io(_)));
            let done = if write && sent { MAYBE_DONE } else { "" };
            Err(Failed {
                text: format!("{FORWARDED}{e}{done}"),
                lost: no_room || broke_off,
                no_room,
            })
        }
    }
}

/// The search for a server that answers one request (ruling M9-Q5).
struct Search<'a> {
    client: &'a Client,
    /// No server is asked after this.
    until: Instant,
    /// How many could not be reached in a row, and how many were lost with the request.
    unsent: usize,
    sent: usize,
    /// The request waited for a server until that was given up, and got its new hold.
    waited: bool,
    last: Option<String>,
}

impl Search<'_> {
    /// The server to ask and its group; the error of the last one, or [`NO_SERVERS`], if there is
    /// none.
    async fn next(&mut self) -> Result<(String, Option<Group>), String> {
        let servers = &self.client.0.servers;
        if self.unsent > 0 && self.unsent.is_multiple_of(servers.len().max(1)) {
            sleep(ROUND).await;
        }
        let none = || self.last.clone().unwrap_or_else(|| NO_SERVERS.to_owned());
        servers.asked().ok_or_else(none)
    }

    /// Notes that `addr` did not answer; the error if that ends the search: its time is over, or the
    /// request, which was sent, is a `write` or was sent as often as there are servers.
    fn lost(&mut self, addr: &str, lost: Lost, write: bool) -> Result<(), String> {
        let servers = &self.client.0.servers;
        servers.failed(addr);
        let (text, over) = match lost {
            Lost::Unsent(e) => {
                self.unsent += 1;
                (e, Instant::now() >= self.until)
            }
            Lost::Sent(e) => {
                self.sent += 1;
                self.unsent = 0;
                self.until = Instant::now() + self.client.hold();
                let e = if write { e + MAYBE_DONE } else { e };
                (e, write || self.sent > servers.len())
            }
        };
        let text = format!("{FORWARDED}{text}");
        if over {
            return Err(text);
        }
        tracing::debug!(server = addr, "the next server is asked: {text}"); // unsu text
        self.last = Some(text);
        Ok(())
    }
}

/// Calls `client` for a task that owns nothing of it.
pub(crate) fn caller(
    client: Client,
) -> impl Fn(Request) -> std::pin::Pin<Box<dyn Future<Output = Result<RawReply, String>> + Send>> {
    move |request| {
        let client = client.clone();
        Box::pin(async move { client.call(request).await })
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::net::SocketAddr;
    use std::sync::Mutex;

    use kiyome_rpc::{Reply, Router, SessionConfig, serve_session};
    use kiyome_testkit::SeededRng;
    use tokio::io::{AsyncReadExt as _, DuplexStream};
    use unsu_config::{Source, Sources, load};
    use unsu_structs::{
        KVSRequest, KeyRequest, KeyringRequest, Node, RegisterRequest, TxnNodeOp, TxnOp, TxnRequest,
    };

    use super::*;
    use crate::Choice;

    /// The servers `a` and `b`: `a` answers no write and no blocking read.
    #[derive(Clone, Default)]
    struct Fake {
        /// What was called, and which connections ended.
        seen: Arc<Mutex<Vec<String>>>,
        /// Nothing reaches `a`.
        cut: Arc<AtomicBool>,
    }

    #[derive(Clone)]
    struct At(String, Fake);

    impl Fake {
        fn note(&self, what: String) {
            self.seen.lock().unwrap().push(what);
        }

        fn took(&self) -> Vec<String> {
            std::mem::take(&mut self.seen.lock().unwrap())
        }
    }

    impl Router for At {
        async fn call(&self, method: String, body: Vec<u8>, _: SocketAddr) -> Reply {
            let index = match kiyome_codec::from_slice::<KeyRequest>(&body) {
                Ok(r) if method == "KVS.Get" && r.min_query_index > 0 => r.min_query_index,
                _ => 0,
            };
            let index = if index > 0 {
                format!(" {index}")
            } else {
                String::new()
            };
            let home = match method.as_str() {
                "Catalog.Register" => {
                    let r: RegisterRequest = kiyome_codec::from_slice(&body).unwrap();
                    format!(" of {:?}", r.datacenter)
                }
                "Txn.Apply" => {
                    let r: TxnRequest = kiyome_codec::from_slice(&body).unwrap();
                    let nodes = r.ops.iter().flatten().filter_map(|op| op.node.as_ref());
                    let nodes: Vec<_> = nodes.map(|op| &op.node.datacenter).collect();
                    format!(" of {nodes:?}")
                }
                _ => String::new(),
            };
            self.1.note(format!("{} {method}{home}{index}", self.0));
            let changes = [
                "KVS.Apply",
                "Internal.KeyringOperation",
                "Internal.EventFire",
            ]
            .contains(&&*method);
            if self.0 == "a" && (changes || !index.is_empty()) {
                std::future::pending::<()>().await;
            }
            if self.0 == "slow" {
                sleep(SOON / 2).await;
            }
            Ok(vec![0x80])
        }
    }

    impl Net for Fake {
        type Stream = DuplexStream;
        type Listener = ();

        async fn accept(&self, (): &()) -> io::Result<(DuplexStream, SocketAddr)> {
            std::future::pending().await
        }

        async fn connect(&self, addr: &str) -> io::Result<DuplexStream> {
            // Nobody ever answers at `c0`, `c1` and so on.
            if addr == "a" && self.cut.load(Ordering::SeqCst) || addr.starts_with('c') {
                std::future::pending::<()>().await;
            }
            let (near, mut far) = tokio::io::duplex(4096);
            let at = At(addr.to_owned(), self.clone());
            tokio::spawn(async move {
                let peer = SocketAddr::from(([10, 0, 0, 1], 1));
                let (name, fake) = (at.0.clone(), at.1.clone());
                // rpc.md §1
                let kind = far.read_u8().await.unwrap();
                if kind == SNAPSHOT_BYTE {
                    let mut header = [0; 512];
                    let n = far.read(&mut header).await.unwrap();
                    let header: SnapshotRequest = kiyome_codec::from_slice(&header[..n]).unwrap();
                    fake.note(format!("{name} snapshot {:?}", header.datacenter));
                    return;
                }
                assert_eq!(kind, 0x04);
                let _ = serve_session(Box::new(far), peer, at, SessionConfig::default()).await;
                fake.note(format!("{name} closed"));
            });
            Ok(near)
        }
    }

    fn read() -> Request {
        Request::KvsGet(Box::<KeyRequest>::default())
    }

    const SOON: Duration = Duration::from_secs(1);

    fn both() -> Vec<String> {
        vec!["a".to_owned(), "b".to_owned()]
    }

    /// A client of `a` and `b`, which asks `a` first.
    fn client() -> (Client, Fake, Arc<Servers>) {
        let net = Fake::default();
        let mut sources = Sources::default();
        let hcl = "data_dir = \"/unused\"\nbind_addr = \"10.0.0.1\"";
        sources.sources.push(Source::Hcl(hcl.into()));
        let cfg = Arc::new(load(&sources).unwrap().config);
        let servers = Arc::new(Servers::fixed(both()));
        let client = Client::new(net.clone(), cfg, None, Arc::clone(&servers));
        (client, net, servers)
    }

    // req: CACHE-001 (rulings M12-Q18, Q20)
    #[test]
    fn a_text_is_a_refusal_unless_it_says_that_nobody_could_answer() {
        for (text, lost, denied) in [
            (NO_LEADER, true, false),
            (unsu_rpc::LEAVING, true, false),
            (NO_PATH, true, false),
            (NO_SERVERS, true, false),
            (STOPPED, true, false),
            (TIMED_OUT, true, false),
            (NO_ROOM, true, false),
            (FULL_FOR_ADDRESS, true, false),
            (FULL, true, false),
            (FULL_OF_BYTES, true, false),
            (
                "the way to the leader broke: RPC session closed",
                true,
                false,
            ),
            // of Consul
            ("EOF", true, false),
            ("i/o deadline reached", true, false),
            (
                "rpc error getting client: failed to get conn: x",
                true,
                false,
            ),
            (
                "Raft leader not found in server lookup mapping",
                true,
                false,
            ),
            ("Permission denied: token lacks permission", false, true),
            ("token does not exist: ACL not found", false, true),
            ("Query not found", false, false),
            ("x: No cluster leader", false, false),
            ("RPC reply: malformed msgpack: x", false, false),
        ] {
            for text in [
                text.to_owned(),
                format!("{FORWARDED}{text}"),
                format!("{FORWARDED}{FORWARDED}{text}"),
            ] {
                let failed = Failed::from(text.clone());
                assert_eq!((failed.lost, failed.denied()), (lost, denied), "{text}");
            }
        }
    }

    // req: WIRE-002 (ruling M9-Q5)
    #[test]
    fn a_reply_that_cannot_be_read_leaves_a_write_open() {
        let seq = || CallError::Seq { sent: 1, got: 2 };
        let text = |e, write| sorted(Err(e), true, write).err().unwrap().text;
        let read = "rpc error making call: reply Seq 2 to call Seq 1";
        assert_eq!(text(seq(), false), read);
        assert_eq!(text(seq(), true), format!("{read}{MAYBE_DONE}"));
        let refused = || CallError::Remote("x".to_owned());
        assert_eq!(text(refused(), true), "rpc error making call: x");
        // ruling: M12-Q19: what the agent has no room for is no refusal; what is too large ends an entry.
        for (e, lost, no_room) in [
            (ReadError::OverBudget, true, true),
            (ReadError::Truncated, true, false),
            (ReadError::TooLarge { limit: 1 }, false, false),
        ] {
            let e = sorted(Err(CallError::Read(e)), true, false).err().unwrap();
            assert_eq!((e.lost, e.no_room), (lost, no_room), "{e:?}");
        }
    }

    // req: WIRE-002 (ruling M9-Q5)
    #[tokio::test(start_paused = true)]
    async fn a_server_whose_answer_nobody_waited_for_is_passed_over() {
        let (client, net, _servers) = client();
        let write = || Request::KvsApply(Box::<KVSRequest>::default());
        // As long as a server may need to find a leader it is the caller's impatience.
        let hold = client.hold();
        for (patience, next) in [(hold, "a"), (hold + SOON, "b")] {
            assert!(timeout(patience, client.call(write())).await.is_err());
            assert_eq!(client.server().as_deref(), Some(next));
        }
        sleep(SOON).await;
        assert_eq!(net.took(), ["a KVS.Apply", "a KVS.Apply", "a closed"]);
        // A blocking read may take its time.
        client.0.servers.failed("b");
        assert!(timeout(hold * 2, client.call(waits())).await.is_err());
        assert_eq!(client.server().as_deref(), Some("a"));
    }

    // req: SEC-002 (agent-operations.md §8.2)
    #[tokio::test(start_paused = true)]
    async fn a_client_asks_one_server() {
        let (client, net, _servers) = client();
        let start = Instant::now();
        let request = Request::InternalKeyringOperation(unsu_rpc::Keyring::default());
        let lost = client.call(request).await.map(drop).unwrap_err();
        assert!(lost.ends_with(MAYBE_DONE), "{lost}");
        // It may ask two pools, and some of them twice.
        assert_eq!(start.elapsed(), client.hold() * 2 + KEYRING);
        sleep(SOON).await;
        assert_eq!(net.took(), ["a Internal.KeyringOperation", "a closed"]);
    }

    // req: EVT-001 (ruling M14-Q15): a second server would send it again.
    #[tokio::test(start_paused = true)]
    async fn an_event_is_sent_once() {
        let (client, net, servers) = client();
        let fire = Request::InternalEventFire(Box::default());
        let call = tokio::spawn(async move { client.call(fire).await.map(drop) });
        sleep(SOON).await;
        // The one that has it goes, and another one is there.
        servers.set(vec!["b".to_owned()], None, &SeededRng::new(1));
        let lost = call.await.unwrap().unwrap_err();
        assert!(lost.ends_with(MAYBE_DONE), "{lost}");
        sleep(SOON).await;
        assert_eq!(net.took(), ["a Internal.EventFire", "a closed"]);
    }

    // req: SEC-002
    #[tokio::test(start_paused = true)]
    async fn the_keys_are_listed_by_the_next_server() {
        let (client, net, servers) = client();
        let list = KeyringRequest {
            operation: "list".to_owned(),
            ..KeyringRequest::default()
        };
        let list = Request::InternalKeyringOperation(unsu_rpc::Keyring(Box::new(list)));
        let call = tokio::spawn(async move { client.call(list).await.map(drop) });
        sleep(SOON).await;
        servers.set(vec!["b".to_owned()], None, &SeededRng::new(1));
        call.await.unwrap().unwrap();
        let took = net.took();
        let asked = took.iter().filter(|call| !call.ends_with("closed"));
        assert!(asked.eq(["a Internal.KeyringOperation", "b Internal.KeyringOperation"]));
    }

    // req: WIRE-002 (ruling M9-Q5)
    #[tokio::test(start_paused = true)]
    async fn a_write_that_still_dials_goes_on_when_its_server_is_gone() {
        let (client, net, servers) = client();
        net.cut.store(true, Ordering::SeqCst);
        let writer = client.clone();
        let write = Request::KvsApply(Box::<KVSRequest>::default());
        let write = tokio::spawn(async move { writer.call(write).await.map(drop) });
        sleep(SOON).await;
        let start = Instant::now();
        servers.set(vec!["b".to_owned()], None, &SeededRng::new(1));
        write.await.unwrap().unwrap();
        assert!(start.elapsed() <= ROUND);
        assert_eq!(net.took(), ["b KVS.Apply"]);
    }

    // req: WIRE-002 (ruling M9-Q5)
    #[tokio::test(start_paused = true)]
    async fn a_call_that_waits_for_a_frozen_server_goes_to_the_next_one() {
        let (client, net, servers) = client();
        let call = |request| {
            let client = client.clone();
            tokio::spawn(async move { client.call(request).await.map(drop) })
        };
        let write = || Request::KvsApply(Box::<KVSRequest>::default());
        // As many as a connection takes.
        let open: Vec<_> = (0..256).map(|_| call(write())).collect();
        sleep(SOON).await;
        assert_eq!(net.took().len(), 256);
        let waiting = [call(read()), call(write())];
        // Gossip needs longer than the search has.
        sleep(client.hold() + SOON).await;
        servers.set(vec!["b".to_owned()], None, &SeededRng::new(1));
        for call in waiting {
            call.await.unwrap().unwrap();
        }
        let mut took = net.took();
        took.retain(|call| !call.ends_with("closed"));
        took.sort();
        assert_eq!(took, ["b KVS.Apply", "b KVS.Get"]);
        for call in open {
            assert!(call.await.unwrap().unwrap_err().ends_with(MAYBE_DONE));
        }
    }

    // req: WIRE-002 (ruling M9-Q5)
    #[tokio::test(start_paused = true)]
    async fn a_call_gets_its_time_once_more_and_no_more() {
        let (client, _net, servers) = client();
        let gone = async {
            // Each server is gone before the dial to it ends.
            for i in 0..u64::MAX {
                servers.set(vec![format!("c{i}")], None, &SeededRng::new(1));
                sleep(SOON * 2).await;
            }
        };
        let start = Instant::now();
        let answer = tokio::select! {
            biased;
            () = gone => unreachable!(),
            answer = client.call(read()) => answer.map(drop),
        };
        assert!(answer.unwrap_err().ends_with(GONE));
        // The first loss, the hold from there, and the next loss.
        assert_eq!(start.elapsed().as_secs(), 10);
    }

    fn waits() -> Request {
        Request::KvsGet(Box::new(KeyRequest {
            min_query_index: 5,
            ..KeyRequest::default()
        }))
    }

    // req: WIRE-001 (rpc.md §9.16)
    #[tokio::test(start_paused = true)]
    async fn what_a_server_stores_names_the_datacenter() {
        let (client, net, _servers) = client();
        let register = |dc: &str| {
            let r = RegisterRequest {
                datacenter: dc.to_owned(),
                ..RegisterRequest::default()
            };
            client.call(Request::CatalogRegister(Box::new(r)))
        };
        register("").await.unwrap();
        register("other").await.unwrap();
        let node = |dc: &str| TxnOp {
            node: Some(Box::new(TxnNodeOp {
                node: Node {
                    datacenter: dc.to_owned(),
                    ..Node::default()
                },
                ..TxnNodeOp::default()
            })),
            ..TxnOp::default()
        };
        let ops = TxnRequest {
            ops: Some(vec![node(""), node("other")]),
            ..TxnRequest::default()
        };
        client.call(Request::TxnApply(Box::new(ops))).await.unwrap();
        let took = net.took();
        assert_eq!(
            took,
            [
                "a Catalog.Register of \"dc1\"",
                "a Catalog.Register of \"other\"",
                "a Txn.Apply of [\"dc1\", \"other\"]"
            ]
        );
    }

    // req: WIRE-001 (rpc.md §6)
    #[tokio::test(start_paused = true)]
    async fn a_snapshot_names_the_datacenter() {
        let (client, net, _servers) = client();
        let request = SnapshotRequest::default();
        // The fake answers nothing.
        assert!(client.save_snapshot(request.clone()).await.is_err());
        assert!(client.restore_snapshot(request, &[][..]).await.is_err());
        let took = net.took();
        assert!(took.len() >= 3, "{took:?}");
        assert!(
            took.iter().all(|t| t.ends_with(" snapshot \"dc1\"")),
            "{took:?}"
        );
        let other = SnapshotRequest {
            datacenter: "other".to_owned(),
            ..SnapshotRequest::default()
        };
        assert!(client.save_snapshot(other).await.is_err());
        assert!(net.took()[0].ends_with(" snapshot \"other\""));
    }

    // req: WIRE-002 (rulings M9-Q3 and Q5)
    #[tokio::test(start_paused = true)]
    async fn a_blocking_read_takes_its_index_to_its_own_group_only() {
        for (other, want) in [
            ("consul", "b KVS.Get 5"),
            ("0000000000000000000000000000000a", "b KVS.Get"),
        ] {
            let (client, net, servers) = client();
            // `both` is what it has, so the order stays.
            servers.set(both(), Group::parse("consul"), &SeededRng::new(1));
            let reader = client.clone();
            let read = tokio::spawn(async move { reader.call(waits()).await.map(drop) });
            sleep(SOON).await;
            servers.set(
                vec!["b".to_owned()],
                Group::parse(other),
                &SeededRng::new(1),
            );
            read.await.unwrap().unwrap();
            let mut took = net.took();
            took.retain(|what| what != "a closed");
            assert_eq!(took, ["a KVS.Get 5", want]);
        }
    }

    /// What a request gives that `slow` answers after half a second, when `a` is the only server known to
    /// be of the group; `then` is found after a second. And how long that takes.
    async fn answered_by_slow(
        request: Request,
        then: Option<Choice>,
    ) -> (Result<(), String>, Duration) {
        let (client, _net, servers) = client();
        let group = || Group::parse("0000000000000000000000000000000a");
        let one = |name: &str| vec![name.to_owned()];
        // Nobody knows a group as the request is sent.
        servers.set(one("slow"), None, &SeededRng::new(1));
        let forming = Choice {
            servers: one("a"),
            nameless: one("slow"),
            group: group(),
            groups: 1,
        };
        let call = tokio::spawn(async move {
            let start = Instant::now();
            (client.call(request).await.map(drop), start.elapsed())
        });
        sleep(SOON / 4).await;
        servers.adopt(forming, &SeededRng::new(1));
        sleep(SOON * 3 / 4).await;
        if let Some(then) = then {
            servers.adopt(then, &SeededRng::new(1));
        }
        call.await.unwrap()
    }

    // req: AGT-003, WIRE-002 (ruling M9-Q3)
    #[tokio::test(start_paused = true)]
    async fn a_write_at_a_server_without_a_group_waits_for_it() {
        let write = || Request::KvsApply(Box::<KVSRequest>::default());
        let found = |servers: &[&str]| Choice {
            servers: servers.iter().map(|s| (*s).to_owned()).collect(),
            group: Group::parse("0000000000000000000000000000000a"),
            ..Choice::default()
        };
        let ours = answered_by_slow(write(), Some(found(&["a", "slow"]))).await;
        assert_eq!(ours, (Ok(()), SOON));
        let maybe = Err(format!("{FORWARDED}{GONE}{MAYBE_DONE}"));
        let of_another = answered_by_slow(write(), Some(found(&["a"]))).await;
        assert_eq!(of_another, (maybe.clone(), SOON));
        // The end of the call: three holds.
        let never = answered_by_slow(write(), None).await;
        assert_eq!(never, (maybe, 21 * SOON));
    }

    // req: AGT-003 (ruling M9-Q3)
    #[tokio::test(start_paused = true)]
    async fn a_read_at_a_server_without_a_group_does_not_wait() {
        let read = answered_by_slow(read(), None).await;
        assert_eq!(read, (Ok(()), SOON / 2));
    }

    // req: AGT-003 (ruling M9-Q3)
    #[tokio::test(start_paused = true)]
    async fn a_write_at_a_server_of_consul_does_not_wait() {
        let (client, _net, servers) = client();
        // `None`: those of unsu while no server at all has a group.
        for group in [Group::parse("consul"), None] {
            servers.set(vec!["b".to_owned()], group, &SeededRng::new(1));
            let start = Instant::now();
            let write = Request::KvsApply(Box::<KVSRequest>::default());
            client.call(write).await.unwrap();
            assert_eq!(start.elapsed(), Duration::ZERO);
        }
    }

    // req: WIRE-002 (rulings of Phase 2 after A7: a server that gossip marks as gone)
    #[tokio::test(start_paused = true)]
    async fn a_connection_to_a_server_that_is_gone_is_closed() {
        let (client, net, servers) = client();
        let closing = tokio::spawn(client.clone().close_gone(CancellationToken::new()));
        let gone = || servers.set(vec!["b".to_owned()], None, &SeededRng::new(1));

        // One without a call under way.
        client.call(read()).await.unwrap();
        sleep(SOON).await;
        assert_eq!(net.took(), ["a KVS.Get"]);
        gone();
        sleep(SOON).await;
        assert_eq!(net.took(), ["a closed"]);

        // One with a write: it ends, and is not sent again.
        servers.set(both(), None, &SeededRng::new(1));
        if client.server().as_deref() == Some("b") {
            servers.failed("b");
        }
        let write = Request::KvsApply(Box::<KVSRequest>::default());
        let (writer, start) = (client.clone(), Instant::now());
        let write = tokio::spawn(async move { writer.call(write).await });
        sleep(SOON).await;
        gone();
        let e = write.await.unwrap().err().unwrap();
        assert_eq!(start.elapsed(), SOON);
        assert_eq!(e, format!("{FORWARDED}{GONE}{MAYBE_DONE}"));
        // The CLI knows this text by its end.
        let e = unsu_api::Error::Status {
            code: 500,
            body: e,
            index: None,
        };
        assert!(e.may_have_been_done());
        sleep(SOON).await;
        assert_eq!(net.took(), ["a KVS.Apply", "a closed"]);
        client.call(read()).await.unwrap();
        assert_eq!(net.took(), ["b KVS.Get"]);
        closing.abort();
    }
}
