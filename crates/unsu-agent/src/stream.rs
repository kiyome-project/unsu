//! The client of `Subscribe` (`agent.md` §11): many streams on one connection of the type `0x08`.

use std::collections::HashMap;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::{Buf as _, Bytes, BytesMut};
use h2::client::{Builder, Connection, ResponseFuture, SendRequest};
use h2::{Ping, PingPong, Reason, RecvStream};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, Request, StatusCode};
use kiyome_rpc::BoxIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until, timeout};
use tracing::debug;
use unsu_rpc::NO_SERVERS;
use unsu_rpc::subscribe::{Event, Message as _, SUBSCRIBE, SubscribeRequest};
use unsu_server::{LARGE, Permit, RPC_GRPC};

use crate::Client;
use crate::cache::{Account, BYTES, Held};
use crate::client::LEADS_ELSEWHERE;
use crate::look::{ANSWER, LOOK, Look, Other};

/// A message that has begun goes on within this time, as it holds its room.
// ruling: M12-Q21
const STALLED: Duration = Duration::from_secs(60);

/// The windows of a stream and of the connection (ruling M12-Q13).
const STREAM_WINDOW: u32 = 1 << 20;
const WINDOW: u32 = 16 << 20;
/// What `h2` lets small DATA frames cost before it ends the connection: each that waits for its reader
/// costs 256 less its bytes, so that it takes no more memory than the window lets it. The least message of
/// an instance, one that went, takes some 64 bytes, and a server of Consul may send each in a frame of
/// its own: a window full of them costs three times its size. 200,000 frames of one byte cost as much.
const FRAMES: usize = 3 * WINDOW as usize;
/// The streams that may begin before the server says how many it takes: all of an agent's (ruling
/// M12-Q11), and as many of them again that have just ended.
const STREAMS: usize = 4096;
/// Of an answer (unsu value).
const HEADERS: u32 = 16 << 10;

/// The compressed flag and the length before each message (`rpc.md` §8.2).
const PREFIX: usize = 5;
/// A longer message is a failure (`agent.md` §11.4).
const MESSAGE: usize = 8 << 20;

const GRPC_STATUS: &str = "grpc-status";
const GRPC_MESSAGE: &str = "grpc-message";
/// The most bytes of the text of a server that are kept (unsu value).
const TEXT: usize = 512;
/// The bytes of all begun messages beside a full cache (unsu value): the rows make room for theirs, so
/// that a small message always finds some.
const BEGUN: usize = 16 << 20;

/// Why there is no next message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Lost {
    /// The server has no streams: status 12.
    Refused,
    /// It takes no more of them, or it is lost: the next one goes to another server.
    Elsewhere(String),
    /// This stream alone failed.
    Again(String),
}

/// The streams of this agent, all on one connection as long as its server takes them. Clones share it.
#[derive(Clone)]
pub(crate) struct Streams(Arc<Inner>);

struct Inner {
    client: Client,
    /// The bytes of this agent's cache, with the parts of messages that wait for their rest.
    bytes: Account,
    at: Mutex<At>,
    /// Held by whoever dials, with the last failure: those who waited for it fail with it.
    dialling: tokio::sync::Mutex<Option<(Instant, String)>>,
}

#[derive(Default)]
struct At {
    /// The server of the next stream, if that is not the one that calls go to.
    server: Option<String>,
    /// The connections with a stream, by their server. There are several only if one was full.
    all: HashMap<String, Weak<Conn>>,
}

/// A connection. It ends with its last stream.
struct Conn {
    server: String,
    send: SendRequest<Bytes>,
    state: Arc<State>,
    look: Arc<Look>,
}

#[derive(Default)]
struct State {
    /// Why this agent ended it.
    ended: OnceLock<&'static str>,
    out_of_contact: watch::Sender<Option<Instant>>,
}

/// A socket, and when the last byte came.
struct Heard {
    io: BoxIo,
    at: Arc<Mutex<Instant>>,
}

fn last(at: &Mutex<Instant>) -> Instant {
    *at.lock().unwrap_or_else(PoisonError::into_inner)
}

impl AsyncRead for Heard {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        if buf.filled().len() > before {
            *self.at.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Heard {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

impl Streams {
    pub fn new(client: Client, bytes: Account) -> Self {
        Self(Arc::new(Inner {
            client,
            bytes,
            at: Mutex::default(),
            dialling: tokio::sync::Mutex::default(),
        }))
    }

    /// Sends `request`; whether the server takes it is known with the first message.
    pub async fn subscribe(&self, request: &SubscribeRequest) -> Result<Reading, Lost> {
        let conn = self.0.connection().await?;
        let lost = |e: &str| {
            // Also if it is the only server: a connection that ends takes no more streams.
            self.0.at().all.remove(&conn.server);
            self.0.leave(&conn.server);
            Lost::Elsewhere(format!("{}: {e}", conn.server))
        };
        let message = request.encode_to_vec();
        let length = u32::try_from(message.len()).unwrap_or(u32::MAX);
        let message = [&[0][..], &length.to_be_bytes(), &message].concat();
        // rpc.md §9.14
        let request = Request::post(format!("http://{}{SUBSCRIBE}", conn.server))
            .header(CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .body(())
            .map_err(|e| Lost::Again(e.to_string()))?;
        let ready = timeout(ANSWER, conn.send.clone().ready()).await;
        // unsu text
        let mut calls = ready
            .map_err(|_| lost("no room for another stream"))?
            .map_err(|e| lost(&e.to_string()))?;
        let (response, mut body) = calls
            .send_request(request, false)
            .map_err(|e| lost(&e.to_string()))?;
        // Its error can be a refusal that was faster: `Reading::next` has that.
        let _ = body.send_data(message.into(), true);
        Ok(Reading {
            streams: Arc::clone(&self.0),
            state: Body::Asked(response),
            read: BytesMut::new(),
            read_at: Instant::now(),
            held: self.0.bytes.none(),
            conn,
        })
    }
}

impl Inner {
    fn at(&self) -> MutexGuard<'_, At> {
        self.at.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The server of the next stream.
    fn next(&self) -> Option<String> {
        let own = self.at().server.clone();
        own.filter(|server| self.client.knows(server))
            .or_else(|| self.client.server())
    }

    /// The next stream goes to another server than `server`.
    fn leave(&self, server: &str) {
        if self.next().is_some_and(|now| now == server) {
            let after = self.client.after(server);
            self.at().server = after;
        }
    }

    fn open(&self, server: &str) -> Option<Arc<Conn>> {
        let conn = self.at().all.get(server)?.upgrade()?;
        conn.state.ended.get().is_none().then_some(conn)
    }

    async fn connection(self: &Arc<Self>) -> Result<Arc<Conn>, Lost> {
        let since = Instant::now();
        let next = || {
            self.next()
                .ok_or_else(|| Lost::Elsewhere(NO_SERVERS.to_owned()))
        };
        if let Some(conn) = self.open(&next()?) {
            return Ok(conn);
        }
        let mut failed = self.dialling.lock().await;
        // Whoever dialled before may have left the server or lost it.
        let mut server = next()?;
        if let Some(conn) = self.open(&server) {
            return Ok(conn);
        }
        if let Some((at, why)) = &*failed
            && *at > since
        {
            return Err(Lost::Elsewhere(why.clone()));
        }
        let mut look = self.client.look(&server);
        let mut sight = look.seen().await;
        if let Some(Other::Leads(other)) = sight.as_ref().map(|sight| &sight.other) {
            server.clone_from(other);
            self.at().server = Some(server.clone());
            if let Some(conn) = self.open(&server) {
                return Ok(conn);
            }
            look = self.client.look(&server);
            sight = look.seen().await;
        }
        let is_known = sight.is_some_and(|sight| sight.out().is_none() || sight.is_told);
        let conn = if is_known {
            match self.client.dial_to(&server, RPC_GRPC).await {
                Ok(io) => self.start(&server, io, look).await,
                Err(e) => Err(e.to_string()),
            }
        } else {
            // unsu text
            Err("the server does not say how old its state is".to_owned())
        };
        match conn {
            Ok(conn) => Ok(conn),
            Err(e) => {
                let why = format!("{server}: {e}");
                self.leave(&server);
                *failed = Some((Instant::now(), why.clone()));
                Err(Lost::Elsewhere(why))
            }
        }
    }

    /// A connection to `server` over `io`, which runs.
    async fn start(
        self: &Arc<Self>,
        server: &str,
        io: BoxIo,
        look: Arc<Look>,
    ) -> Result<Arc<Conn>, String> {
        let mut builder = Builder::new();
        builder
            .enable_push(false)
            .initial_window_size(STREAM_WINDOW)
            .initial_connection_window_size(WINDOW)
            .data_frame_budget(FRAMES)
            .initial_max_send_streams(STREAMS)
            .max_header_list_size(HEADERS);
        let heard = Arc::new(Mutex::new(Instant::now()));
        let io = Heard {
            io,
            at: Arc::clone(&heard),
        };
        let (send, mut io) = timeout(ANSWER, builder.handshake(io))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        let out = look.out();
        let state = Arc::new(State {
            out_of_contact: watch::Sender::new(out),
            ..State::default()
        });
        let conn = Arc::new(Conn {
            server: server.to_owned(),
            send,
            state: Arc::clone(&state),
            look: Arc::clone(&look),
        });
        let mut at = self.at();
        at.all.retain(|_, conn| conn.strong_count() > 0);
        at.all.insert(server.to_owned(), Arc::downgrade(&conn));
        at.server = Some(server.to_owned());
        drop(at);
        let ping = io.ping_pong();
        let (inner, server) = (Arc::clone(self), server.to_owned());
        tokio::spawn(async move { inner.keep(&server, io, (ping, &heard), &look, &state).await });
        Ok(conn)
    }

    /// Runs a connection to its end.
    async fn keep(
        &self,
        server: &str,
        mut io: Connection<Heard, Bytes>,
        (ping, heard): (Option<PingPong>, &Mutex<Instant>),
        look: &Look,
        state: &State,
    ) {
        let left = async {
            tokio::select! {
                // unsu texts
                () = self.client.gone(server) => "the server is gone from the pool",
                () = silence(ping, heard) => "no answer to a PING",
                () = self.watch(look, state) => LEADS_ELSEWHERE,
            }
        };
        let ended = tokio::select! {
            ended = &mut io => ended.map_err(|e| e.to_string()),
            why = left => {
                // Nobody knows when it fell silent, or what the last look at it would have seen.
                let good = look.good().map_or(last(heard), |good| good.min(last(heard)));
                state.out_of_contact.send_modify(|out| {
                    out.get_or_insert(good);
                });
                // Before the streams know that the connection ends.
                let _ = state.ended.set(why);
                Err(why.to_owned())
            }
        };
        let _ = state.ended.set("the connection ended");
        if let Err(why) = ended {
            debug!(server, "the connection of the streams ended: {why}");
            self.leave(server);
            return;
        }
        // The last stream ended: the next one goes where calls go then.
        let mut at = self.at();
        if at.server.as_deref() == Some(server) {
            at.server = None;
        }
    }

    /// Tells what the looks see, until another server has a leader and this one does not: streams go there.
    async fn watch(&self, look: &Look, state: &State) {
        let mut sights = look.sight.clone();
        loop {
            let sight = sights.borrow_and_update().clone();
            if let Some(sight) = sight {
                let out = sight.out();
                let is_new = |was: &mut Option<Instant>| std::mem::replace(was, out) != out;
                state.out_of_contact.send_if_modified(is_new);
                if let Other::Leads(other) = sight.other {
                    self.at().server = Some(other);
                    return;
                }
            }
            if sights.changed().await.is_err() {
                // Not as long as `look` is there.
                std::future::pending::<()>().await;
            }
        }
    }
}

/// Ends once the server has said nothing at all for [`ANSWER`] after a PING, one each [`LOOK`]
/// (`agent.md` §11.4). On a slow line the answer comes behind all that the server has sent before, so any
/// byte is a sign of life.
// rulings: M12-Q13, Q21
async fn silence(ping: Option<PingPong>, heard: &Mutex<Instant>) {
    let Some(mut ping) = ping else {
        // Nobody else took it.
        return;
    };
    let mut at = Instant::now();
    loop {
        sleep_until(at).await;
        let mut answer = std::pin::pin!(ping.ping(Ping::opaque()));
        let sent = Instant::now();
        loop {
            let silent = last(heard).max(sent) + ANSWER;
            tokio::select! {
                answer = &mut answer => {
                    if answer.is_err() {
                        return;
                    }
                    break;
                }
                () = sleep_until(silent) => {}
            }
            if last(heard) + ANSWER <= Instant::now() {
                return;
            }
        }
        at += LOOK;
    }
}

enum Body {
    Asked(ResponseFuture),
    Read(RecvStream),
}

/// A stream. Dropped before its end it is reset with `CANCEL`.
pub(crate) struct Reading {
    streams: Arc<Inner>,
    state: Body,
    /// What came of the next messages.
    read: BytesMut,
    /// When the last of it came.
    read_at: Instant,
    /// For `read`, which can be 8 MiB of each stream.
    held: Held,
    conn: Arc<Conn>,
}

impl Reading {
    /// Since when the server is without a leader or silent, so that this stream says nothing new; it is not
    /// known at once. A silent server ends the stream.
    pub fn out_of_contact(&self) -> watch::Receiver<Option<Instant>> {
        self.conn.state.out_of_contact.subscribe()
    }

    /// The server it comes from.
    pub fn server(&self) -> &str {
        &self.conn.server
    }

    /// The server has told something new.
    pub fn tells(&self) {
        self.conn.look.again();
    }

    /// The next message. Whoever drops the future misses none.
    pub async fn next(&mut self) -> Result<Event, Lost> {
        loop {
            if let Some(event) = self.message().await? {
                return Ok(event);
            }
            let body = match &mut self.state {
                Body::Read(body) => body,
                Body::Asked(response) => {
                    let answer = response.await.map_err(|e| self.lost(&e))?;
                    if answer.status() != StatusCode::OK {
                        // unsu text
                        return Err(Lost::Again(format!("HTTP status {}", answer.status())));
                    }
                    let (head, body) = answer.into_parts();
                    if body.is_end_stream() {
                        return Err(self.ended(&head.headers));
                    }
                    self.state = Body::Read(body);
                    continue;
                }
            };
            let has_begun = !self.read.is_empty();
            let next = tokio::select! {
                biased;
                next = body.data() => next,
                () = sleep_until(self.read_at + STALLED), if has_begun => {
                    // unsu text
                    return Err(Lost::Again("a message stopped".to_owned()));
                }
            };
            match next {
                Some(Ok(bytes)) => {
                    // At once, so that only the connection's window bounds what others get.
                    let released = body.flow_control().release_capacity(bytes.len());
                    released.map_err(|e| self.lost(&e))?;
                    if !bytes.is_empty() {
                        self.read_at = Instant::now();
                    }
                    self.read.extend_from_slice(&bytes);
                }
                Some(Err(e)) => return Err(self.lost(&e)),
                None => {
                    let trailers = body.trailers().await.map_err(|e| self.lost(&e))?;
                    return Err(self.ended(&trailers.unwrap_or_default()));
                }
            }
        }
    }

    /// The first message of what was read, if it is there to its end.
    async fn message(&mut self) -> Result<Option<Event>, Lost> {
        let again = |why: &str| Err(Lost::Again(why.to_owned()));
        // unsu texts
        let length = match self.read.first_chunk::<PREFIX>() {
            None => None,
            Some([0, length @ ..]) => Some(u32::from_be_bytes(*length) as usize),
            Some(_) => return again("a compressed message"),
        };
        if length.is_some_and(|length| length > MESSAGE) {
            return again("a message of more than 8 MiB");
        }
        let Some(length) = length.filter(|length| self.read.len() - PREFIX >= *length) else {
            // Twice for the growth of the buffer.
            if !self.held.resize(2 * self.read.len(), BYTES + BEGUN) {
                return again("the cache has no room for a message");
            }
            return Ok(None);
        };
        let permit = Permit::acquire(length > LARGE).await;
        self.read.advance(PREFIX);
        let message = self.read.split_to(length).freeze();
        if self.read.is_empty() {
            // Its room goes with the message.
            self.read = BytesMut::new();
        }
        // Before the message counts among the rows. It can be more than before if the next one has begun:
        // by one frame, and the next look holds it against the bound.
        self.held.resize(2 * self.read.len(), usize::MAX);
        let event = permit.run(|| Event::read(message));
        event.map_or_else(|e| again(&e), |event| Ok(Some(event)))
    }

    /// Why the stream broke off.
    fn lost(&self, e: &h2::Error) -> Lost {
        let ended = self.conn.state.ended.get().copied();
        let why = ended.map_or_else(|| e.to_string(), ToOwned::to_owned);
        if e.is_reset() && e.reason() != Some(Reason::REFUSED_STREAM) {
            return Lost::Again(why);
        }
        self.streams.leave(&self.conn.server);
        Lost::Elsewhere(format!("{}: {why}", self.conn.server))
    }

    /// What the end of the stream says (`agent.md` §11.4).
    fn ended(&self, headers: &HeaderMap) -> Lost {
        let text = |name| {
            let text = headers.get(name).map_or(&b""[..], |v| v.as_bytes());
            String::from_utf8_lossy(text.get(..TEXT).unwrap_or(text)).into_owned()
        };
        let status = text(GRPC_STATUS);
        let why = format!("grpc-status {status:?} {:?}", text(GRPC_MESSAGE));
        match &*status {
            "12" => Lost::Refused,
            "8" | "14" => {
                self.streams.leave(&self.conn.server);
                Lost::Elsewhere(format!("{}: {why}", self.conn.server))
            }
            _ => Lost::Again(why),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::HashSet;
    use std::io;
    use std::net::SocketAddr;

    use h2::server::SendResponse;
    use http::{HeaderValue, Response};
    use kiyome_rpc::{Net, Reply, Router, SessionConfig, TurmoilNet, serve_session};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream, duplex};
    use tokio::task::JoinHandle;
    use unsu_config::{Config, Source, Sources, load};
    use unsu_rpc::subscribe::{Instance, Named, Node, Payload, ServiceHealth};
    use unsu_structs::{IndexedCheckServiceNodes, RegisterRequest, ServiceSpecificRequest};
    use unsu_testkit::recorded_message;

    use super::*;
    use crate::support::{self, Cluster, NodeOpts, Pki, wait_until};

    pub(crate) const S: Duration = Duration::from_secs(1);

    /// What a server does with the call for a name.
    type Play = Arc<dyn Fn(String, SendResponse<Bytes>) + Send + Sync>;

    #[derive(Default)]
    pub(crate) struct World {
        /// Those that know a leader.
        pub(crate) leaders: HashSet<String>,
        /// When each last had one. It says nothing of a server that is not in it.
        pub(crate) led: HashMap<String, Instant>,
        /// How often each was looked at.
        pub(crate) looks: HashMap<String, usize>,
        /// Nobody can connect to them, and connections break.
        pub(crate) down: HashSet<String>,
        /// They take connections and say nothing any more.
        pub(crate) silent: HashSet<String>,
        /// They take no more calls on the connections there are.
        pub(crate) going: HashSet<String>,
        /// How often all connections for calls broke; new ones are taken at once.
        pub(crate) cuts: usize,
        /// The connections of type `0x08`, by their server.
        pub(crate) opened: Vec<String>,
        pub(crate) closed: Vec<String>,
        dials: usize,
        /// The open connections of any type by their server, and the most there were at a time.
        pub(crate) open: HashMap<String, (usize, usize)>,
        /// The head and the body of each call.
        pub(crate) calls: Vec<(http::request::Parts, Bytes)>,
        /// What `Health.ServiceNodes` answers for a service; without it nobody has one, at index 1.
        pub(crate) health: HashMap<String, IndexedCheckServiceNodes>,
        /// Nobody may read a key.
        pub(crate) denies_keys: bool,
        /// The text that it answers instead.
        pub(crate) refuses: Option<String>,
        /// The requests for it, and how many of them wait.
        pub(crate) asked: Vec<ServiceSpecificRequest>,
        pub(crate) waiting: usize,
    }

    #[derive(Clone)]
    pub(crate) struct Servers {
        world: Arc<Mutex<World>>,
        changed: Arc<watch::Sender<()>>,
        play: Play,
        /// What a connection holds that nobody has read yet.
        pub(crate) pipe: usize,
    }

    #[derive(Clone)]
    struct At(String, Servers);

    impl Servers {
        pub(crate) fn new(
            play: impl Fn(String, SendResponse<Bytes>) + Send + Sync + 'static,
        ) -> Self {
            let leaders = ["a", "b"].map(str::to_owned).into();
            Self {
                world: Arc::new(Mutex::new(World {
                    leaders,
                    ..World::default()
                })),
                changed: Arc::default(),
                play: Arc::new(play),
                pipe: 64 << 10,
            }
        }

        pub(crate) fn with<T>(&self, change: impl FnOnce(&mut World) -> T) -> T {
            let mut world = self.world.lock().unwrap();
            for led in world.leaders.clone() {
                world.led.insert(led, Instant::now());
            }
            let done = change(&mut world);
            drop(world);
            self.changed.send_replace(());
            done
        }

        pub(crate) async fn until(&self, is_so: impl Fn(&World) -> bool) {
            let mut changed = self.changed.subscribe();
            while !is_so(&self.world.lock().unwrap()) {
                changed.changed().await.unwrap();
            }
        }

        pub(crate) fn client(&self, servers: &[&str]) -> Client {
            let servers = servers.iter().map(|&s| s.to_owned()).collect();
            Client::of(self.clone(), config(""), servers)
        }

        fn streams(&self, servers: &[&str]) -> Streams {
            Streams::new(self.client(servers), Account::default())
        }

        /// One connection of type `0x08`.
        async fn serve(&self, server: &str, io: DuplexStream) {
            let mut builder = h2::server::Builder::new();
            builder.max_concurrent_streams(4096);
            let mut conn = builder.handshake::<_, Bytes>(io).await.unwrap();
            let is = |set: &HashSet<String>| set.contains(server);
            let mut is_going = false;
            loop {
                tokio::select! {
                    biased;
                    () = self.until(|w| is(&w.down)) => return,
                    () = self.until(|w| is(&w.silent)) => std::future::pending().await,
                    () = self.until(|w| is(&w.going)), if !is_going => {
                        conn.graceful_shutdown();
                        is_going = true;
                    }
                    call = conn.accept() => {
                        let Some(Ok((call, respond))) = call else {
                            return;
                        };
                        let (world, play) = (Arc::clone(&self.world), Arc::clone(&self.play));
                        tokio::spawn(async move {
                            let (head, mut body) = call.into_parts();
                            let mut read = Vec::new();
                            while let Some(Ok(bytes)) = body.data().await {
                                read.extend_from_slice(&bytes);
                            }
                            let request = SubscribeRequest::decode(&read[PREFIX..]).unwrap();
                            world.lock().unwrap().calls.push((head, read.into()));
                            play(request.one.unwrap().key, respond);
                        });
                    }
                }
            }
        }
    }

    impl At {
        async fn health(&self, r: ServiceSpecificRequest) -> Reply {
            let servers = &self.1;
            servers.with(|w| w.asked.push(r.clone()));
            let said = |w: &World| {
                let said = w.health.get(&r.service_name).cloned();
                said.unwrap_or(IndexedCheckServiceNodes {
                    index: 1,
                    known_leader: true,
                    ..IndexedCheckServiceNodes::default()
                })
            };
            if r.min_query_index > 0 {
                servers.with(|w| w.waiting += 1);
                let _waits = Waits(servers.clone());
                let wait = unsu_server::least_wait(r.max_query_time);
                let first = servers.with(|w| said(w).index);
                // A restore ends the wait too.
                let is_over = |w: &World| {
                    let index = said(w).index;
                    index > r.min_query_index || index < first || w.refuses.is_some()
                };
                drop(tokio::time::timeout(wait, servers.until(is_over)).await);
            }
            if let Some(text) = servers.with(|w| w.refuses.clone()) {
                return Err(text.into());
            }
            Ok(kiyome_codec::to_vec(&servers.with(|w| said(w))).unwrap())
        }
    }

    struct Open(Servers, String);

    impl Drop for Open {
        fn drop(&mut self) {
            self.0.with(|w| w.open.get_mut(&self.1).unwrap().0 -= 1);
        }
    }

    struct Waits(Servers);

    impl Drop for Waits {
        fn drop(&mut self) {
            self.0.with(|w| w.waiting -= 1);
        }
    }

    impl Router for At {
        async fn call(&self, method: String, body: Vec<u8>, _: SocketAddr) -> Reply {
            let servers = &self.1;
            let reply = match &*method {
                "Health.ServiceNodes" => {
                    self.health(kiyome_codec::from_slice(&body).unwrap()).await
                }
                "KVS.Get" if servers.with(|w| w.denies_keys) => {
                    Err("Permission denied: no key:read".to_owned().into())
                }
                "KVS.Get" => {
                    let asked: unsu_structs::KeyRequest = kiyome_codec::from_slice(&body).unwrap();
                    assert!(asked.allow_stale);
                    Ok(servers.with(|w| {
                        *w.looks.entry(self.0.clone()).or_default() += 1;
                        let known = w.leaders.contains(&self.0);
                        let contact = w.led.get(&self.0).map_or(0, |at| at.elapsed().as_nanos());
                        let meta = unsu_structs::IndexedDirEntries {
                            known_leader: known,
                            last_contact: i64::try_from(contact).unwrap(),
                            ..Default::default()
                        };
                        kiyome_codec::to_vec(&meta).unwrap()
                    }))
                }
                "Status.Leader" => {
                    let leads = servers.with(|w| w.leaders.contains(&self.0));
                    let leader = if leads { "192.0.2.1:8300" } else { "" };
                    Ok(unsu_rpc::status_leader_reply(Some(leader)))
                }
                other => panic!("{other}"),
            };
            servers.until(|w| !w.silent.contains(&self.0)).await;
            reply
        }
    }

    impl Net for Servers {
        type Stream = DuplexStream;
        type Listener = ();

        async fn accept(&self, (): &()) -> io::Result<(DuplexStream, SocketAddr)> {
            std::future::pending().await
        }

        async fn connect(&self, addr: &str) -> io::Result<DuplexStream> {
            let is_down = self.with(|w| {
                w.dials += 1;
                w.down.contains(addr)
            });
            if addr == "nobody" {
                std::future::pending::<()>().await;
            }
            if is_down {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            let (near, mut far) = duplex(self.pipe);
            let (servers, addr) = (self.clone(), addr.to_owned());
            servers.with(|w| {
                let (now, most) = w.open.entry(addr.clone()).or_default();
                *now += 1;
                *most = (*most).max(*now);
            });
            let open = Open(self.clone(), addr.clone());
            tokio::spawn(async move {
                let _open = open;
                match far.read_u8().await {
                    Ok(RPC_GRPC) => {
                        servers.with(|w| w.opened.push(addr.clone()));
                        servers.serve(&addr, far).await;
                        servers.with(|w| w.closed.push(addr));
                    }
                    Ok(0x04) => {
                        let peer = SocketAddr::from(([10, 0, 0, 1], 1));
                        let at = At(addr.clone(), servers.clone());
                        let config = SessionConfig::default();
                        let cuts = servers.with(|w| w.cuts);
                        tokio::select! {
                            _ = serve_session(Box::new(far), peer, at, config) => {}
                            () = servers.until(|w| w.cuts > cuts || w.down.contains(&addr)) => {}
                        }
                    }
                    _ => {}
                }
            });
            Ok(near)
        }
    }

    pub(crate) fn config(hcl: &str) -> Arc<Config> {
        let mut sources = Sources::default();
        let hcl = format!("data_dir = \"/unused\"\nbind_addr = \"10.0.0.1\"\n{hcl}");
        sources.sources.push(Source::Hcl(hcl));
        Arc::new(load(&sources).unwrap().config)
    }

    pub(crate) fn named(name: &str) -> SubscribeRequest {
        SubscribeRequest {
            topic: 1,
            datacenter: "dc1".into(),
            one: Some(Named { key: name.into() }),
            ..SubscribeRequest::default()
        }
    }

    pub(crate) fn end(index: u64) -> Event {
        Event {
            index,
            payload: Some(Payload::EndOfSnapshot(true)),
        }
    }

    /// An instance whose message has `bytes` bytes.
    pub(crate) fn sized(bytes: usize) -> Event {
        let of = |n: usize| {
            let instance = Instance {
                node: Some(Node {
                    name: "n".repeat(n),
                    ..Node::default()
                }),
                ..Instance::default()
            };
            let health = ServiceHealth {
                gone: false,
                instance: Some(instance),
            };
            Event {
                index: 7,
                payload: Some(Payload::Health(health.into())),
            }
        };
        let around = of(bytes).encoded_len() - bytes;
        (0..8)
            .map(|less| of(bytes - around + less))
            .find(|event| event.encoded_len() == bytes)
            .unwrap()
    }

    pub(crate) fn framed(event: &Event) -> Vec<u8> {
        let message = event.encode_to_vec();
        let length = u32::try_from(message.len()).unwrap().to_be_bytes();
        [&[0][..], &length, &message].concat()
    }

    fn status(status: &str) -> HeaderMap {
        HeaderMap::from_iter([
            (
                GRPC_STATUS.parse().unwrap(),
                HeaderValue::from_str(status).unwrap(),
            ),
            (
                GRPC_MESSAGE.parse().unwrap(),
                HeaderValue::from_static("why"),
            ),
        ])
    }

    /// The head of an answer, whose body follows.
    pub(crate) fn answer(mut respond: SendResponse<Bytes>) -> h2::SendStream<Bytes> {
        respond.send_response(Response::new(()), false).unwrap()
    }

    pub(crate) fn refuse(mut respond: SendResponse<Bytes>, with: &str) {
        let mut answer = Response::new(());
        *answer.headers_mut() = status(with);
        respond.send_response(answer, true).unwrap();
    }

    /// Sends `bytes` once there is room for them.
    pub(crate) async fn put(body: &mut h2::SendStream<Bytes>, bytes: Bytes) -> bool {
        body.reserve_capacity(bytes.len());
        while body.capacity() < bytes.len() {
            let more = std::future::poll_fn(|cx| body.poll_capacity(cx)).await;
            if !matches!(more, Some(Ok(_))) {
                return false;
            }
        }
        body.send_data(bytes, false).is_ok()
    }

    /// One message, and then nothing more.
    fn quiet(respond: SendResponse<Bytes>) {
        let mut body = answer(respond);
        body.send_data(framed(&end(1)).into(), false).unwrap();
        hold(body);
    }

    /// Keeps the stream until the client goes.
    pub(crate) fn hold(mut body: h2::SendStream<Bytes>) {
        tokio::spawn(async move {
            let _ = std::future::poll_fn(|cx| body.poll_reset(cx)).await;
        });
    }

    async fn first(streams: &Streams, name: &str) -> Result<Reading, Lost> {
        let mut reading = streams.subscribe(&named(name)).await?;
        assert_eq!(reading.next().await?, end(1));
        Ok(reading)
    }

    // req: WIRE-001
    #[tokio::test]
    async fn the_request_is_the_recorded_one() {
        let servers = Servers::new(|_, respond| quiet(respond));
        let streams = servers.streams(&["a"]);
        // rpc.md §9.18, and field 3 of agent.md §11.2
        let request = SubscribeRequest {
            datacenter: "unsu-ref".into(),
            ..named("web")
        };
        let with_token = SubscribeRequest {
            token: "t".into(),
            ..request.clone()
        };
        for (request, recorded) in [
            (request, r#"{1: 1, 5: "unsu-ref", 10: {1: "web"}}"#),
            (
                with_token,
                r#"{1: 1, 3: "t", 5: "unsu-ref", 10: {1: "web"}}"#,
            ),
        ] {
            let mut reading = streams.subscribe(&request).await.unwrap();
            reading.next().await.unwrap();
            let (head, body) = servers.with(|w| w.calls.pop().unwrap());
            let message = recorded_message(recorded).unwrap();
            assert_eq!(
                body[..PREFIX],
                [0, 0, 0, 0, u8::try_from(message.len()).unwrap()]
            );
            assert_eq!(body[PREFIX..], message);
            assert_eq!((head.method.as_str(), head.uri.path()), ("POST", SUBSCRIBE));
            assert_eq!(head.uri.scheme_str(), Some("http"));
            let header = |name: &str| head.headers.get(name).map(|v| v.to_str().unwrap());
            assert_eq!(header("content-type"), Some("application/grpc"));
            assert_eq!(header("te"), Some("trailers"));
        }
    }

    // req: WIRE-001, CACHE-002
    #[tokio::test]
    async fn messages_in_any_frames() {
        let some = [end(1), sized(300), end(2), Event::default(), sized(40)];
        let bytes: Bytes = some.iter().flat_map(framed).collect::<Vec<_>>().into();
        let length = bytes.len();
        let large = |more: usize| -> Bytes { framed(&sized(MESSAGE + more)).into() };
        let servers = Servers::new(move |name, respond| {
            let mut body = answer(respond);
            let bytes = bytes.clone();
            tokio::spawn(async move {
                let mut rest = Vec::new();
                match &*name {
                    "single bytes" => {
                        for i in 0..length {
                            assert!(put(&mut body, bytes.slice(i..=i)).await);
                        }
                    }
                    "one frame" => rest = framed(&end(3)).repeat(1000),
                    "large" => {
                        for part in large(0).chunks(10_000) {
                            assert!(put(&mut body, Bytes::copy_from_slice(part)).await);
                        }
                    }
                    "too large" => rest = large(1)[..100].to_vec(),
                    "compressed" => rest = [&[1][..], &framed(&end(1))[1..]].concat(),
                    "no message" => rest = vec![0, 0, 0, 0, 1, 0xff],
                    "short" => rest = vec![0, 0, 0, 0, 9, 1, 2],
                    "stays" => {
                        body.send_data(framed(&end(1)).into(), false).unwrap();
                        return hold(body);
                    }
                    cut => {
                        let cut: usize = cut.parse().unwrap();
                        assert!(put(&mut body, bytes.slice(..cut)).await);
                        tokio::task::yield_now().await;
                        assert!(put(&mut body, bytes.slice(cut..)).await);
                    }
                }
                body.send_data(rest.into(), false).unwrap();
                body.send_trailers(status("0")).unwrap();
            });
        });
        let streams = servers.streams(&["a"]);
        // So that the connection does.
        let stays = first(&streams, "stays").await.unwrap();
        let read = async |name: &str| {
            let mut reading = streams.subscribe(&named(name)).await.unwrap();
            let mut all = Vec::new();
            loop {
                match reading.next().await {
                    Ok(event) => all.push(event),
                    Err(Lost::Again(why)) => return (all, why),
                    Err(e) => panic!("{name}: {e:?}"),
                }
            }
        };
        let ended = |why: &str| why.contains("grpc-status \"0\"");
        for cut in 1..length {
            let (all, why) = read(&cut.to_string()).await;
            assert!(all == some && ended(&why), "{cut}: {why}");
        }
        let (all, why) = read("single bytes").await;
        assert!(all == some && ended(&why), "{why}");
        let (all, why) = read("one frame").await;
        assert!(all == vec![end(3); 1000] && ended(&why), "{why}");
        let (all, why) = read("large").await;
        assert!(all == [sized(MESSAGE)] && ended(&why), "{why}");
        for (name, want) in [
            ("too large", "8 MiB"),
            ("compressed", "compressed"),
            ("no message", "decode"),
            ("short", "grpc-status \"0\""),
        ] {
            let (all, why) = read(name).await;
            assert!(all.is_empty() && why.contains(want), "{name}: {why}");
        }
        // All that on one connection, and nothing is held any more.
        assert_eq!(servers.with(|w| w.opened.len()), 1);
        assert_eq!(streams.0.bytes.used(), 0);
        drop(stays);
    }

    // req: CACHE-002 (agent.md §11.4)
    #[tokio::test]
    async fn each_end_has_its_meaning() {
        let servers = Servers::new(|name, mut respond| {
            let (when, how) = name.split_once(' ').unwrap();
            if when == "first" {
                match how {
                    "HTTP 503" => {
                        let mut answer = Response::new(());
                        *answer.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
                        respond.send_response(answer, true).unwrap();
                    }
                    "reset" => respond.send_reset(Reason::INTERNAL_ERROR),
                    "refused" => respond.send_reset(Reason::REFUSED_STREAM),
                    _ => refuse(respond, how),
                }
                return;
            }
            let mut body = answer(respond);
            body.send_data(framed(&end(1)).into(), false).unwrap();
            match how {
                "nothing" => body.send_data(Bytes::new(), true).unwrap(),
                "reset" => {
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        body.send_reset(Reason::INTERNAL_ERROR);
                    });
                }
                _ => body.send_trailers(status(how)).unwrap(),
            }
        });
        let streams = servers.streams(&["a", "b"]);
        let after = [
            "0", "2", "3", "8", "10", "12", "14", "x", "reset", "nothing",
        ];
        let first = [
            "2", "3", "8", "10", "12", "14", "HTTP 503", "reset", "refused",
        ];
        let ends = after.map(|how| ("after", how)).into_iter();
        // A connection ends with its last stream, and the next one then goes to the first server.
        let mut all = Vec::new();
        for (when, how) in ends.chain(first.map(|how| ("first", how))) {
            let mut reading = streams
                .subscribe(&named(&format!("{when} {how}")))
                .await
                .unwrap();
            let from = reading.conn.server.clone();
            if when == "after" {
                assert_eq!(reading.next().await, Ok(end(1)));
            }
            let lost = reading.next().await.unwrap_err();
            let want = match how {
                "12" => lost == Lost::Refused,
                "8" | "14" | "refused" => matches!(&lost, Lost::Elsewhere(_)),
                _ => matches!(&lost, Lost::Again(_)),
            };
            assert!(want, "{when} {how}: {lost:?}");
            // The next stream goes to the other server, or not.
            let moves = matches!(lost, Lost::Elsewhere(_));
            assert_eq!(streams.0.next().unwrap() != from, moves, "{when} {how}");
            all.push(reading);
        }
    }

    // req: CACHE-002, ARC-6
    #[tokio::test]
    async fn a_connection_that_breaks_or_goes_takes_no_more() {
        let servers = Servers::new(|_, respond| quiet(respond));
        let streams = servers.streams(&["a", "b"]);
        let mut all = Vec::new();
        for name in ["x", "y"] {
            all.push(first(&streams, name).await.unwrap());
        }
        // It has been asked for its leader; a server that cannot be reached is not tried again at once.
        tokio::time::sleep(S / 10).await;
        servers.with(|w| w.down.insert("a".into()));
        for reading in &mut all {
            let lost = reading.next().await;
            assert!(matches!(&lost, Err(Lost::Elsewhere(_))), "{lost:?}");
        }
        servers.with(|w| w.down.clear());
        let mut stays = first(&streams, "x").await.unwrap();
        assert_eq!(servers.with(|w| w.opened.clone()), ["a", "b"]);

        // GOAWAY: what is there goes on, the next one goes elsewhere. The same with one server alone.
        servers.with(|w| w.going.insert("b".into()));
        tokio::time::sleep(S / 10).await;
        servers.with(|w| w.going.clear());
        let mut tries = 0;
        let next = loop {
            tries += 1;
            if let Ok(reading) = first(&streams, "y").await {
                break reading;
            }
        };
        assert!(tries <= 2, "{tries}");
        assert_eq!(servers.with(|w| w.opened.clone()), ["a", "b", "a"]);
        assert!(tokio::time::timeout(S / 10, stays.next()).await.is_err());

        let alone = servers.streams(&["a"]);
        let mut stays = first(&alone, "x").await.unwrap();
        servers.with(|w| w.going.insert("a".into()));
        tokio::time::sleep(S / 10).await;
        servers.with(|w| w.going.clear());
        while first(&alone, "y").await.is_err() {}
        assert!(tokio::time::timeout(S / 10, stays.next()).await.is_err());
        drop(next);
    }

    // req: CACHE-002 (ruling M12-Q14)
    #[tokio::test]
    async fn a_full_server_keeps_the_streams_it_has() {
        let full = Arc::new(Mutex::new(false));
        let is_full = Arc::clone(&full);
        let servers = Servers::new(move |name, respond| {
            if *is_full.lock().unwrap() && name != "b" {
                refuse(respond, "14");
            } else {
                quiet(respond);
            }
        });
        let streams = servers.streams(&["a", "b"]);
        let mut old = first(&streams, "x").await.unwrap();
        *full.lock().unwrap() = true;
        let lost = first(&streams, "y").await;
        assert!(matches!(lost, Err(Lost::Elsewhere(_))));
        let other = first(&streams, "b").await.unwrap();
        assert_eq!(servers.with(|w| w.opened.clone()), ["a", "b"]);
        assert!(tokio::time::timeout(S / 10, old.next()).await.is_err());
        // Both are full: it goes round, and opens no more connections.
        for _ in 0..4 {
            assert!(first(&streams, "y").await.is_err());
        }
        assert_eq!(servers.with(|w| w.opened.len()), 2);
        drop(other);
    }

    // req: CACHE-002, ARC-6
    #[tokio::test]
    async fn a_stream_ends_with_its_reader_and_the_connection_with_the_last() {
        let resets = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&resets);
        let servers = Servers::new(move |name, respond| {
            let (mut body, seen) = (answer(respond), Arc::clone(&seen));
            body.send_data(framed(&end(1)).into(), false).unwrap();
            tokio::spawn(async move {
                let reason = std::future::poll_fn(|cx| body.poll_reset(cx)).await;
                seen.lock().unwrap().push((name, reason.unwrap()));
            });
        });
        let streams = servers.streams(&["a"]);
        let mut x = first(&streams, "x").await.unwrap();
        let y = first(&streams, "y").await.unwrap();
        drop(y);
        tokio::time::sleep(S / 10).await;
        assert_eq!(*resets.lock().unwrap(), [("y".to_owned(), Reason::CANCEL)]);
        assert!(tokio::time::timeout(S / 10, x.next()).await.is_err());
        assert!(servers.with(|w| w.closed.is_empty()));
        drop(x);
        tokio::time::timeout(S, servers.until(|w| w.closed.len() == 1))
            .await
            .unwrap();
        // The next one goes where calls go.
        assert_eq!(streams.0.at().server, None);
        first(&streams, "x").await.unwrap();
        assert_eq!(servers.with(|w| w.opened.len()), 2);
    }

    // req: CACHE-002 (agent.md §11.4)
    #[tokio::test(start_paused = true)]
    async fn a_silent_server_is_left() {
        let servers = Servers::new(|_, respond| quiet(respond));
        let streams = servers.streams(&["a", "b"]);
        let mut reading = first(&streams, "x").await.unwrap();
        // It answers for as long as it is there.
        assert!(tokio::time::timeout(S * 200, reading.next()).await.is_err());
        servers.with(|w| w.silent.insert("a".into()));
        let start = Instant::now();
        let lost = reading.next().await;
        assert!(start.elapsed() <= S * 40, "{:?}", start.elapsed());
        let Err(Lost::Elsewhere(why)) = lost else {
            panic!("{lost:?}");
        };
        assert_eq!(why, "a: no answer to a PING");
        first(&streams, "x").await.unwrap();
        assert_eq!(servers.with(|w| w.opened.clone()), ["a", "b"]);
    }

    // req: CACHE-002 (ruling M12-Q21)
    #[tokio::test(start_paused = true)]
    async fn a_slow_line_is_not_a_silent_one() {
        // 2 Mbit/s behind a buffer of 4 MiB, which streams that never end keep full: the answer to a PING
        // takes 16 s.
        let servers = Servers::new(|_, respond| {
            let mut body = answer(respond);
            let part = Bytes::from(framed(&sized(10_000)));
            tokio::spawn(async move { while put(&mut body, part.clone()).await {} });
        });
        let (far, mut line) = duplex(4 << 20);
        let (near, mut client) = duplex(64 << 10);
        let is_dead = Arc::new(Mutex::new(false));
        let dead = Arc::clone(&is_dead);
        tokio::spawn(async move {
            let (mut from_server, mut to_server) = tokio::io::split(&mut line);
            let (mut from_client, mut to_client) = tokio::io::split(&mut client);
            let down = async {
                let mut some = vec![0; 25_000];
                while !*dead.lock().unwrap() {
                    let n = from_server.read(&mut some).await.unwrap();
                    to_client.write_all(&some[..n]).await.unwrap();
                    tokio::time::sleep(S / 10).await;
                }
                std::future::pending::<()>().await;
            };
            let up = tokio::io::copy(&mut from_client, &mut to_server);
            let _ = tokio::join!(down, up);
        });
        let of_server = servers.clone();
        tokio::spawn(async move { of_server.serve("a", far).await });
        let streams = servers.streams(&["a"]);
        let look = streams.0.client.look("a");
        let conn = streams.0.start("a", Box::new(near), look).await.unwrap();
        let mut all = Vec::new();
        for i in 0..8 {
            all.push(streams.subscribe(&named(&i.to_string())).await.unwrap());
        }
        drop(conn);
        let start = Instant::now();
        while start.elapsed() < S * 300 {
            for reading in &mut all {
                assert_eq!(reading.next().await, Ok(sized(10_000)));
            }
        }
        *is_dead.lock().unwrap() = true;
        let start = Instant::now();
        let lost = loop {
            if let Err(lost) = all[0].next().await {
                break lost;
            }
        };
        assert!(start.elapsed() <= S * 41, "{:?}", start.elapsed());
        assert_eq!(lost, Lost::Elsewhere("a: no answer to a PING".into()));
        assert!(all[0].out_of_contact().borrow().is_some());
    }

    // req: ARC-6 (ruling M12-Q21)
    #[tokio::test(start_paused = true)]
    async fn a_message_that_stops_gives_its_room_back() {
        let servers = Servers::new(|name, respond| {
            let mut body = answer(respond);
            tokio::spawn(async move {
                assert!(put(&mut body, Bytes::from_static(&BEGIN)).await);
                // One of them goes on, slowly.
                if name == "slow" {
                    loop {
                        tokio::time::sleep(S * 50).await;
                        assert!(put(&mut body, Bytes::from_static(&[0])).await);
                    }
                }
                hold(body);
            });
        });
        let streams = servers.streams(&["a"]);
        let mut slow = streams.subscribe(&named("slow")).await.unwrap();
        let mut stops = streams.subscribe(&named("stops")).await.unwrap();
        let start = Instant::now();
        let (lost, waits) = tokio::join!(stops.next(), async {
            tokio::time::timeout(S * 300, slow.next()).await
        });
        assert_eq!(lost, Err(Lost::Again("a message stopped".into())));
        assert!(waits.is_err(), "{waits:?}");
        assert_eq!(start.elapsed(), S * 300);
        drop((slow, stops));
        assert_eq!(streams.0.bytes.used(), 0);
    }

    // req: CACHE-002 (ruling M12-Q13)
    #[tokio::test(start_paused = true)]
    async fn one_without_a_leader_is_left() {
        let servers = Servers::new(|_, respond| quiet(respond));
        let streams = servers.streams(&["a", "b"]);
        let mut reading = first(&streams, "x").await.unwrap();
        let out = reading.out_of_contact();
        let since = |out: &watch::Receiver<Option<Instant>>| *out.borrow();
        tokio::time::sleep(S * 35).await;
        assert_eq!(since(&out), None);
        // Neither has one: the next look says so, and since when, and it stays.
        let good = Instant::now();
        servers.with(|w| w.leaders.clear());
        tokio::time::sleep(S * 31).await;
        let at = since(&out).unwrap();
        assert_eq!(at, good);
        assert!(tokio::time::timeout(S * 300, reading.next()).await.is_err());
        assert_eq!(since(&out), Some(at));
        servers.with(|w| w.leaders.insert("a".into()));
        // The next look sees one, and the one 5 s later too.
        tokio::time::sleep(S * 36).await;
        assert_eq!(since(&out), None);
        // The other one has one.
        servers.with(|w| w.leaders = ["b".to_owned()].into());
        let start = Instant::now();
        let lost = reading.next().await;
        assert!(start.elapsed() <= S * 61);
        assert!(
            matches!(&lost, Err(Lost::Elsewhere(why)) if why.contains("no leader")),
            "{lost:?}"
        );
        first(&streams, "x").await.unwrap();
        assert_eq!(servers.with(|w| w.opened.clone()), ["a", "b"]);
    }

    // req: CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn who_may_not_read_keys_knows_who_has_a_leader() {
        let servers = Servers::new(|_, respond| quiet(respond));
        servers.with(|w| w.denies_keys = true);
        let streams = servers.streams(&["a", "b"]);
        let reading = first(&streams, "x").await.unwrap();
        let out = reading.out_of_contact();
        tokio::time::sleep(S * 35).await;
        assert_eq!(*out.borrow(), None);
        // Nobody says since when: it is since the last look that saw one.
        let good = Instant::now();
        servers.with(|w| w.leaders.clear());
        tokio::time::sleep(S * 31).await;
        let at = out.borrow().unwrap();
        assert!(at <= good && good - at <= S * 30);
        // And a new stream is not used, as its rows could be of any age.
        drop(reading);
        let lost = first(&servers.streams(&["a", "b"]), "x").await.err();
        let Some(Lost::Elsewhere(why)) = lost else {
            panic!("{lost:?}");
        };
        assert!(why.contains("how old"), "{why}");
    }

    // req: CACHE-002 (ruling M12-Q25)
    #[tokio::test(start_paused = true)]
    async fn a_bad_server_beside_a_good_one_is_no_old_loss() {
        let client = Servers::new(|_, respond| quiet(respond)).client(&["a", "b"]);
        let old = Instant::now();
        tokio::time::sleep(S * 100).await;
        client.looked(None);
        let good = Instant::now();
        tokio::time::sleep(S).await;
        // Nobody has been lost since then.
        client.looked(Some(old));
        assert_eq!(client.lost(), Some(good));
        client.looked(Some(Instant::now()));
        assert_eq!(client.lost(), Some(good));
        client.looked(None);
        assert_eq!(client.lost(), None);
    }

    // req: CACHE-002 (ruling M12-Q13)
    #[tokio::test(start_paused = true)]
    async fn one_that_is_gone_is_left_at_once() {
        let servers = Servers::new(|_, respond| quiet(respond));
        let client = servers.client(&["a", "b"]);
        let streams = Streams::new(client.clone(), Account::default());
        let mut reading = first(&streams, "x").await.unwrap();
        // Calls go to another one: the streams stay.
        client.known(&["b", "a"]);
        assert!(tokio::time::timeout(S, reading.next()).await.is_err());
        client.known(&["b"]);
        let start = Instant::now();
        assert!(matches!(reading.next().await, Err(Lost::Elsewhere(_))));
        assert!(start.elapsed() < S / 10);
        first(&streams, "x").await.unwrap();
        assert_eq!(servers.with(|w| w.opened.clone()), ["a", "b"]);
        client.known(&[]);
        let none = first(&streams, "x").await.err();
        assert_eq!(none, Some(Lost::Elsewhere(NO_SERVERS.into())));
    }

    // req: ARC-6 (ruling M12-Q21)
    #[tokio::test(start_paused = true)]
    async fn the_question_for_a_leader_dials_no_connection_more() {
        let servers = Servers::new(|_, respond| quiet(respond));
        let streams = servers.streams(&["a", "b"]);
        let stays = streams.subscribe(&named("x")).await.unwrap();
        tokio::time::sleep(S * 300).await;
        // One for the calls and one for the streams.
        assert_eq!(servers.with(|w| w.dials), 2);
        drop(stays);
    }

    // req: ARC-6
    #[tokio::test(start_paused = true)]
    async fn who_waits_for_a_dial_shares_its_end() {
        let servers = Servers::new(|_, respond| quiet(respond));
        let streams = servers.streams(&["nobody"]);
        let start = Instant::now();
        let all = (0..500).map(|_| {
            let streams = streams.clone();
            tokio::spawn(async move { first(&streams, "x").await })
        });
        let all: Vec<_> = all.collect();
        for one in all {
            let lost = one.await.unwrap().err();
            assert!(matches!(lost, Some(Lost::Elsewhere(_))), "{lost:?}");
        }
        assert!(start.elapsed() < S * 6, "{:?}", start.elapsed());
        assert_eq!(servers.with(|w| w.dials), 1);
        // With another server, all wait for the first look and then go there.
        let streams = servers.streams(&["nobody", "a"]);
        let start = Instant::now();
        let all = (0..500).map(|_| {
            let streams = streams.clone();
            tokio::spawn(async move { first(&streams, "x").await.unwrap() })
        });
        let all: Vec<_> = all.collect();
        for one in all {
            one.await.unwrap();
        }
        assert!(start.elapsed() < S * 6, "{:?}", start.elapsed());
        assert_eq!(servers.with(|w| w.opened.clone()), ["a"]);
    }

    /// The memory of this process that is no file, in bytes.
    fn memory() -> usize {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find_map(|l| l.strip_prefix("RssAnon:"));
        let kib = line.unwrap().trim().trim_end_matches(" kB");
        kib.parse::<usize>().unwrap() << 10
    }

    // req: CACHE-002, ARC-6 (ruling M12-Q13)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_large_view_holds_up_no_other() {
        const SMALL: usize = 200;
        let small: Bytes = framed(&sized(64)).into();
        let large: Bytes = framed(&sized(MESSAGE)).into();
        let servers = Servers::new(move |name, respond| {
            let mut body = answer(respond);
            let (small, large) = (small.clone(), large.clone());
            tokio::spawn(async move {
                let i: usize = name.parse().unwrap();
                if i == 0 {
                    for at in (0..large.len()).step_by(16 << 10) {
                        let part = large.slice(at..large.len().min(at + (16 << 10)));
                        assert!(put(&mut body, part).await);
                    }
                } else if i <= 1000 {
                    for _ in 0..SMALL {
                        assert!(put(&mut body, small.clone()).await);
                    }
                }
                assert!(put(&mut body, framed(&end(9)).into()).await);
                hold(body);
            });
        });
        let streams = servers.streams(&["a"]);
        let all = (0..2048).map(|i: usize| {
            let streams = streams.clone();
            tokio::spawn(async move {
                let mut reading = streams.subscribe(&named(&i.to_string())).await.unwrap();
                let mut n = 0;
                loop {
                    let event = reading
                        .next()
                        .await
                        .unwrap_or_else(|e| panic!("{i}: {e:?}"));
                    if event == end(9) {
                        break;
                    }
                    n += 1;
                }
                (reading, n)
            })
        });
        let all: Vec<_> = all.collect();
        let mut readings = Vec::new();
        for (i, one) in all.into_iter().enumerate() {
            let (reading, n) = one.await.unwrap();
            let want = if i == 0 {
                1
            } else if i <= 1000 {
                SMALL
            } else {
                0
            };
            assert_eq!(n, want, "{i}");
            readings.push(reading);
        }
        assert_eq!(servers.with(|w| w.opened.len()), 1);
        assert_eq!(streams.0.bytes.used(), 0);
    }

    /// A frame without flags (RFC 9113 §4.1).
    fn frame(kind: u8, stream: usize, body: &[u8]) -> Vec<u8> {
        let length = u32::try_from(body.len()).unwrap().to_be_bytes();
        let stream = u32::try_from(stream).unwrap().to_be_bytes();
        [&length[1..], &[kind, 0], &stream, body].concat()
    }

    const DATA: u8 = 0;
    const HEADERS_FRAME: u8 = 1;
    const SETTINGS: u8 = 4;
    const CONTINUATION: u8 = 9;
    const END_HEADERS: u8 = 4;
    const ACK: u8 = 1;

    /// A server that writes `frames` once it has `calls`, whatever else the client says.
    fn flood(
        calls: usize,
        frames: impl Iterator<Item = Vec<u8>> + Send + 'static,
    ) -> (BoxIo, JoinHandle<io::Result<()>>) {
        let (near, far) = duplex(64 << 10);
        let (mut from, mut to) = tokio::io::split(far);
        let task = tokio::spawn(async move {
            to.write_all(&frame(SETTINGS, 0, &[])).await?;
            // RFC 9113 §3.4
            let mut preface = [0; 24];
            from.read_exact(&mut preface).await?;
            let mut heads = 0;
            while heads < calls {
                let mut head = [0; 9];
                from.read_exact(&mut head).await?;
                heads += usize::from(head[3] == HEADERS_FRAME);
                let mut body = vec![0; usize::from(head[1]) << 8 | usize::from(head[2])];
                from.read_exact(&mut body).await?;
            }
            tokio::spawn(async move { tokio::io::copy(&mut from, &mut tokio::io::sink()).await });
            // The windows of the client hold from then on.
            let mut taken = frame(SETTINGS, 0, &[]);
            taken[4] = ACK;
            to.write_all(&taken).await?;
            for frame in frames {
                to.write_all(&frame).await?;
            }
            // It stays until the client goes.
            loop {
                tokio::time::sleep(S / 10).await;
                to.write_all(&frame(SETTINGS, 0, &[])).await?;
            }
        });
        (Box::new(near), task)
    }

    /// Reads one message of each of 2048 streams until `enough` of them have ended; with 0 for some
    /// seconds. Says how many MiB that took and how the streams ended, and asserts that nothing is held
    /// once they are dropped.
    async fn read_all(streams: &Streams, enough: usize) -> (usize, Vec<Lost>) {
        let (ended, _) = tokio::sync::watch::channel(0);
        let before = memory();
        let mut all = Vec::new();
        for i in 0..2048 {
            all.push(streams.subscribe(&named(&i.to_string())).await.unwrap());
        }
        let all = all.into_iter().map(|mut reading| {
            let count = ended.clone();
            tokio::spawn(async move {
                let mut others = count.subscribe();
                let over = async {
                    if enough == 0 {
                        tokio::time::sleep(S * 5).await;
                    } else {
                        others.wait_for(|n| *n >= enough).await.unwrap();
                    }
                };
                let ended = tokio::select! {
                    biased;
                    ended = reading.next() => Some(ended),
                    () = over => None,
                };
                count.send_modify(|n| *n += usize::from(ended.is_some()));
                (reading, ended)
            })
        });
        let all: Vec<_> = all.collect();
        let (mut readings, mut lost) = (Vec::new(), Vec::new());
        for one in all {
            let (reading, ended) = one.await.unwrap();
            readings.push(reading);
            lost.extend(ended.map(Result::unwrap_err));
        }
        let takes = memory().saturating_sub(before) >> 20;
        assert!(streams.0.bytes.used() <= BYTES + BEGUN);
        drop(readings);
        assert_eq!(streams.0.bytes.used(), 0);
        (takes, lost)
    }

    /// The begin of a message of 8 MiB.
    const BEGIN: [u8; PREFIX] = [0, 0, 0x80, 0, 0];

    // req: ARC-6
    // The flood answers no PING, and the clock stands while there is something to do.
    #[tokio::test(start_paused = true)]
    async fn small_frames_take_no_memory() {
        for data in [&[0][..], &[]] {
            let streams = Servers::new(|_, _| {}).streams(&["a"]);
            let ids = || (0..2048).map(|i| 2 * i + 1);
            // `:status: 200` (RFC 7541, appendix A)
            let heads = ids().map(|id| {
                let mut head = frame(HEADERS_FRAME, id, &[0x88]);
                head[4] = END_HEADERS;
                [head, frame(DATA, id, &BEGIN)].concat()
            });
            let rest = (0..200).flat_map(move |_| ids().map(|id| frame(DATA, id, data)));
            let (io, _task) = flood(2048, heads.chain(rest));
            let _conn = streams
                .0
                .start("a", io, streams.0.client.look("a"))
                .await
                .unwrap();
            // Frames of one byte are read as they come; so many without any are an attack.
            let want = if data.is_empty() { 2048 } else { 0 };
            let (takes, lost) = read_all(&streams, want).await;
            assert!(takes < 64, "{takes} MiB");
            assert_eq!(lost.len(), want, "{:?}", lost.first());
            assert!(lost.iter().all(|l| matches!(l, Lost::Elsewhere(_))));
        }
    }

    // req: CACHE-002, ARC-6
    // As above.
    #[tokio::test(start_paused = true)]
    async fn small_messages_may_fill_the_windows() {
        // Messages of 64 bytes, each in a frame, for 16 streams whose readers are slow.
        let event = sized(64);
        let small = framed(&event);
        let each = STREAM_WINDOW as usize / small.len();
        let ids = || (0..16).map(|i| 2 * i + 1);
        let heads = ids().map(|id| {
            let mut head = frame(HEADERS_FRAME, id, &[0x88]);
            head[4] = END_HEADERS;
            head
        });
        let rest = (0..each).flat_map(move |_| {
            let small = small.clone();
            ids().map(move |id| frame(DATA, id, &small))
        });
        let (io, _task) = flood(16, heads.chain(rest));
        let streams = Servers::new(|_, _| {}).streams(&["a"]);
        let _conn = streams
            .0
            .start("a", io, streams.0.client.look("a"))
            .await
            .unwrap();
        let mut all = Vec::new();
        for _ in 0..16 {
            all.push(streams.subscribe(&named("x")).await.unwrap());
        }
        // Until all of it is there.
        tokio::time::sleep(S * 2).await;
        for reading in &mut all {
            for _ in 0..each {
                assert_eq!(reading.next().await.as_ref(), Ok(&event));
            }
        }
    }

    // req: ARC-6
    #[tokio::test]
    async fn a_message_of_many_empty_checks_takes_no_memory() {
        // {10: {2: {3: {}, 3: {}, …}}}: decoded, 4 MiB of it take 1.6 GiB.
        let field = |tag: u8, body: &[u8]| {
            let mut field = vec![tag << 3 | 2];
            let mut length = body.len();
            while length > 0x7f {
                field.push(u8::try_from(length & 0x7f).unwrap() | 0x80);
                length >>= 7;
            }
            field.push(u8::try_from(length).unwrap());
            [&field, body].concat()
        };
        let message = field(10, &field(2, &[3 << 3 | 2, 0].repeat(2 << 20)));
        let length = u32::try_from(message.len()).unwrap().to_be_bytes();
        let framed = Bytes::from([&[0][..], &length, &message].concat());
        let servers = Servers::new(move |_, respond| {
            let (mut body, framed) = (answer(respond), framed.clone());
            tokio::spawn(async move {
                for part in framed.chunks(10_000) {
                    if !put(&mut body, framed.slice_ref(part)).await {
                        return;
                    }
                }
                hold(body);
            });
        });
        let streams = servers.streams(&["a"]);
        let mut reading = streams.subscribe(&named("x")).await.unwrap();
        let before = memory();
        let lost = reading.next().await.unwrap_err();
        let takes = memory().saturating_sub(before) >> 20;
        assert!(takes < 64, "{takes} MiB");
        let many = |l: &Lost| matches!(l, Lost::Again(why) if why.contains("too many elements"));
        assert!(many(&lost), "{lost:?}");
    }

    // req: ARC-6
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn begins_of_messages_have_a_bound() {
        let part = Bytes::from(vec![0; 10 << 10]);
        // 200 MiB in all
        let servers = Servers::new(move |_, respond| {
            let (mut body, part) = (answer(respond), part.clone());
            tokio::spawn(async move {
                let mut goes_on = put(&mut body, Bytes::from_static(&BEGIN)).await;
                for _ in 0..10 {
                    goes_on = goes_on && put(&mut body, part.clone()).await;
                }
                hold(body);
            });
        });
        let streams = servers.streams(&["a"]);
        // The first one is refused when there is no room left.
        let (takes, lost) = read_all(&streams, 500).await;
        assert!(takes < 2 * (BYTES >> 20), "{takes} MiB");
        let no_room = |l: &Lost| matches!(l, Lost::Again(why) if why.contains("no room"));
        assert!(lost.iter().all(no_room), "{:?}", lost.first());
    }

    // req: ARC-6
    #[tokio::test]
    async fn long_headers_end_the_connection() {
        // A value of 16,000 bytes: 127, and the rest in groups of seven bits (RFC 7541 §5.1, §6.2.2).
        let header = [&[0, 1, b'x', 0x7f, 0x81, 124][..], &[b'y'; 16_000]].concat();
        // Two of them, and headers that never end (RFC 9113 §6.10).
        for (n, ends) in [(2, true), (1 << 20, false)] {
            let mut end = frame(CONTINUATION, 1, &header);
            if ends {
                end[4] = END_HEADERS;
            }
            let header = header.clone();
            let begin = std::iter::once(frame(HEADERS_FRAME, 1, &[0x88]));
            let more = (1..n).map(move |_| frame(CONTINUATION, 1, &header));
            let (io, task) = flood(1, begin.chain(more).chain([end]));
            let streams = Servers::new(|_, _| {}).streams(&["a"]);
            let conn = streams
                .0
                .start("a", io, streams.0.client.look("a"))
                .await
                .unwrap();
            let mut reading = streams.subscribe(&named("x")).await.unwrap();
            assert!(Arc::ptr_eq(&conn, &reading.conn));
            let lost = tokio::time::timeout(S * 5, reading.next()).await.unwrap();
            assert!(lost.is_err(), "{lost:?}");
            drop((reading, conn));
            // Nobody reads it any more.
            assert!(task.await.unwrap().is_err());
        }
    }

    /// A stream from a real server of unsu.
    fn at_a_server(of_servers: &str, own: &str) {
        let mut sim = support::sim(200);
        let opts = NodeOpts {
            n: 1,
            hcl: of_servers.to_owned(),
            ..NodeOpts::default()
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        let (cluster, cfg) = (c.clone(), config(own));
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let tls = unsu_config::rpc_tls(&cfg)?;
            let servers = Arc::new(crate::servers::Servers::fixed(vec![support::addr(1)]));
            let client = Client::new(TurmoilNet, cfg, tls, servers);
            let streams = Streams::new(client.clone(), Account::default());
            let mut reading = streams.subscribe(&named("web")).await.unwrap();
            let is_end = |e: &Event| matches!(e.payload, Some(Payload::EndOfSnapshot(true)));
            assert!(is_end(&reading.next().await.unwrap()));
            let request: RegisterRequest = serde_json::from_value(serde_json::json!({
                "Node": "n1", "Address": "192.0.2.1", "Service": {"Service": "WEB", "Port": 80}}))?;
            let request = unsu_rpc::Request::CatalogRegister(Box::new(request));
            client.call(request).await?;
            let Some(Payload::Health(health)) = reading.next().await.unwrap().payload else {
                panic!("another message");
            };
            let service = health.instance.unwrap().service.unwrap();
            assert_eq!((service.name.as_str(), service.port), ("WEB", 80));
            // It stays for longer than its server goes without a PING.
            assert!(tokio::time::timeout(S * 100, reading.next()).await.is_err());
            assert_eq!(*reading.out_of_contact().borrow(), None);
            let server = c.server(1).unwrap();
            let open = || server.subscriptions().streams;
            assert_eq!(open(), 1);
            drop(reading);
            wait_until("the end of the stream", || open() == 0).await?;
            Ok(())
        });
        cluster.run(&mut sim);
    }

    // req: CACHE-002, WIRE-001
    #[test]
    fn a_server_of_unsu_tells_it() {
        at_a_server("", "");
    }

    // req: WIRE-006, CACHE-002
    #[test]
    fn with_tls_as_calls_are() {
        let pki = Pki::new();
        let hcl = pki.hcl("verify_incoming = true\n    verify_server_hostname = true");
        at_a_server(&hcl, &hcl);
    }
}
