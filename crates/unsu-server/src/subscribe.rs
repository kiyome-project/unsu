//! `Subscribe` (WIRE-001; `agent.md` §11; rulings M10-Q3, Q4, Q6, Q9, Q13, Q15 to Q17): the health
//! of a service as a stream of messages, on every server from its own state.
//!
//! Each stream sends the way from the version of its [view](crate::view) that it sent last to the
//! latest. It hands HTTP/2 only what the client has a window for, and that as a copy (ruling M10-Q22):
//! so a client that takes nothing holds one old version until it is told to end, and holds up nobody.

use std::future::poll_fn;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use h2::SendStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;
use unsu_rpc::subscribe::{Message as _, Payload, SubscribeRequest, head};

use crate::Server;
use crate::grpc_conn::{RESOURCE_EXHAUSTED, UNIMPLEMENTED, UNKNOWN};
use crate::listen::{IpSlot, IpSlots};
use crate::rare::Rare;
use crate::view::{End, Latest, Message, Subscription, Version, way};

/// How long a client may take nothing while something waits for it (unsu value).
// ruling: M10-Q4
const STALLED: Duration = Duration::from_secs(60);

/// How long a client may wait for its first message or a status (unsu value): for one that never
/// comes an agent waits for ever, and says that the service has no instances (`agent.md` §11.4).
// ruling: M10-Q9
const FIRST: Duration = Duration::from_secs(5);

/// The most that a stream has in HTTP/2 (unsu values, as the next two): one frame of the size that
/// every client takes (RFC 9113 §4.2).
// ruling: M10-Q22
pub(crate) const PART: usize = 16 << 10;

/// What a frame counts at least: HTTP/2 needs some 250 bytes for one, whatever is in it.
const FRAME: usize = 512;

/// The most that all streams of a connection have in HTTP/2.
// ruling: M10-Q23
const ROOM: usize = 256 << 10;

// The codes of agent.md §11.1, §11.3, §11.5.
const INVALID_ARGUMENT: u8 = 3;
const ABORTED: u8 = 10;
const UNAVAILABLE: u8 = 14;

/// How much the streams of a server may take (unsu values).
// rulings: M10-Q11, Q20
#[derive(Clone, Copy, Debug)]
pub struct StreamLimits {
    /// The calls of one client address.
    pub of_one: usize,
    /// Those of all.
    pub all: usize,
    /// The bytes of all views with their rows.
    pub bytes: usize,
    /// Those that only slow streams still hold.
    pub old_bytes: usize,
}

impl Default for StreamLimits {
    fn default() -> Self {
        Self {
            of_one: 8192,
            all: 32_768,
            bytes: 192 << 20,
            old_bytes: 64 << 20,
        }
    }
}

/// The subscriptions of all clients.
pub(crate) struct Subscribers {
    pub(crate) limits: StreamLimits,
    ips: IpSlots,
    free: Arc<Semaphore>,
    /// The lines for one that asks too much, for all that do, and for this server being late.
    of_one: Rare,
    all: Rare,
    late: Rare,
    /// And for a connection that ended because its client asked too much.
    pub(crate) ended: Rare,
}

/// One of the subscriptions that there may be.
pub(crate) struct Place {
    _of_one: IpSlot,
    _of_all: OwnedSemaphorePermit,
}

impl Subscribers {
    pub(crate) fn new(limits: StreamLimits) -> Self {
        Self {
            limits,
            ips: IpSlots::default(),
            free: Arc::new(Semaphore::new(limits.all)),
            of_one: Rare::default(),
            all: Rare::default(),
            late: Rare::default(),
            ended: Rare::default(),
        }
    }

    pub(crate) fn open(&self) -> usize {
        self.limits.all - self.free.available_permits()
    }

    /// A place for a client at `ip`.
    ///
    /// # Errors
    /// A status that sends the client to another server (`agent.md` §11.4), and a line in the log.
    // ruling: M10-Q9: unsu texts.
    pub(crate) fn place(&self, ip: IpAddr) -> Result<Place, Status> {
        let StreamLimits { of_one, all, .. } = self.limits;
        let Some(slot) = IpSlot::take(&self.ips, ip, of_one) else {
            if let Some(left_out) = self.of_one.due() {
                tracing::warn!(%ip, left_out, "a client has {of_one} subscriptions open, the most that one address may have: further ones are sent to another server");
            }
            let text = format!("this client has {of_one} subscriptions open at this server");
            return Err((UNAVAILABLE, text));
        };
        let Ok(permit) = Arc::clone(&self.free).try_acquire_owned() else {
            if let Some(left_out) = self.all.due() {
                tracing::warn!(%ip, left_out, "{all} subscriptions are open, the most that this server takes: further ones are sent to another server");
            }
            let text = format!("this server has {all} subscriptions open");
            return Err((UNAVAILABLE, text));
        };
        Ok(Place {
            _of_one: slot,
            _of_all: permit,
        })
    }
}

/// `grpc-status` and `grpc-message`.
pub(crate) type Status = (u8, String);

/// The end of each stream when the server stops (`agent.md` §11.3).
// ruling: M10-Q8
pub(crate) fn stopping() -> Status {
    let text = "subscription closed by server, server is shutting down";
    (UNKNOWN, text.to_owned())
}

/// The end of a stream whose client has to begin anew (`agent.md` §11.3): the state was replaced, or
/// the client is too slow.
// rulings: M10-Q4, Q6
fn anew() -> Status {
    let text = "subscription closed by server, client must reset state and resubscribe";
    (ABORTED, text.to_owned())
}

impl From<End> for Status {
    fn from(end: End) -> Self {
        match end {
            End::Restored => anew(),
            End::TooLarge(why) => (RESOURCE_EXHAUSTED, why),
            End::Full => {
                // unsu text
                let text = "this server holds as many subscribed services as it may";
                (UNAVAILABLE, text.to_owned())
            }
            End::Slow => {
                // unsu text
                let text = "this client reads too slowly: too many old states wait for it";
                (UNAVAILABLE, text.to_owned())
            }
        }
    }
}

/// The service that `request` asks for, empty for one that never has an instance; or the refusal.
/// `datacenter` is the own one.
fn asked<'a>(request: &'a SubscribeRequest, datacenter: &str) -> Result<&'a str, Status> {
    const HEALTH: i32 = 1;
    const CONNECT: i32 = 2;
    if !request.datacenter.is_empty() && request.datacenter != datacenter {
        // agent.md §11.5, at once. ruling: M10-Q16
        let text = "resolver error: resolver produced no addresses";
        return Err((UNAVAILABLE, text.to_owned()));
    }
    // ruling: M10-Q15. The texts are those of agent.md §11.1 but for one.
    let name = match request.topic {
        HEALTH => "ServiceHealth",
        CONNECT => "ServiceHealthConnect",
        topic @ 3..=18 => {
            // unsu text
            let text = format!("unsu serves no events of topic {topic} yet");
            return Err((UNIMPLEMENTED, text));
        }
        topic => {
            let name = match topic {
                0 => "Unknown".to_owned(),
                19 => "GlobalRateLimit".to_owned(),
                20 => "InferenceGateway".to_owned(),
                _ => topic.to_string(),
            };
            let text = format!("cannot construct subject for topic {name}");
            return Err((INVALID_ARGUMENT, text));
        }
    };
    match &request.one {
        // Nothing for topic 2 yet, as for the plain read (ruling M4c-Q127). No service is without
        // a name, so the view of "" is what is needed: an empty snapshot, then only its end.
        Some(one) if !one.key.is_empty() => Ok(if request.topic == CONNECT {
            ""
        } else {
            &one.key
        }),
        _ if request.all => {
            let text = format!("topic {name} does not support wildcard subscriptions");
            Err((UNKNOWN, text))
        }
        _ => {
            let text = "either WildcardSubject or NamedSubject.Key is required";
            Err((INVALID_ARGUMENT, text.to_owned()))
        }
    }
}

/// A subscription that has something to say.
pub(crate) struct Stream {
    subscription: Subscription,
    first: Arc<Version>,
    /// Whether the client may know something and has to forget it first (`agent.md` §11.3).
    anew: bool,
}

/// The stream that the message of a request asks for.
///
/// # Errors
/// The status that refuses it: whoever got a stream gets a message at once.
pub(crate) async fn begin(server: &Server, message: Option<&[u8]>) -> Result<Stream, Status> {
    let request = message.and_then(|m| SubscribeRequest::decode(m).ok());
    // ruling: M10-Q17: unsu text.
    let malformed = || (INVALID_ARGUMENT, "malformed Subscribe request".to_owned());
    let request = request.ok_or_else(malformed)?;
    let service = asked(&request, &server.0.config.datacenter)?;
    let reader = server.reader();
    let mut caught_up = server.0.caught_up.subscribe();
    let subscription = async {
        // Before that, what is missing here can be there. `server` keeps the sender.
        drop(caught_up.wait_for(|caught_up| *caught_up).await);
        server.0.views.subscribe(&reader, service).await
    };
    let subscription = timeout(FIRST, subscription).await;
    let mut subscription = subscription.map_err(|_| late(server))??;
    let first = subscription.latest()?;
    Ok(Stream {
        subscription,
        first,
        // ruling: M10-Q13: unsu never goes on from an index.
        anew: request.index != 0,
    })
}

/// The refusal of a subscription that has nothing to say within [`FIRST`]: the agent goes to another
/// server (`agent.md` §11.4).
// ruling: M10-Q9: unsu texts.
fn late(server: &Server) -> Status {
    let why = if server.caught_up() {
        "this server is too busy to answer a subscription"
    } else {
        "this server has not caught up with the leader since its start"
    };
    if let Some(left_out) = server.0.subscribers.late.due() {
        tracing::warn!(left_out, "sent an agent to another server: {why}");
    }
    (UNAVAILABLE, why.to_owned())
}

impl Stream {
    /// Sends until something ends the stream; gives its status, `None` when the client is gone.
    pub(crate) async fn run(self, out: &mut Out<'_>) -> Option<Status> {
        self.send_all(out).await.err().flatten()
    }

    async fn send_all(mut self, out: &mut Out<'_>) -> Result<(), Option<Status>> {
        let anew = self.anew.then(|| (0, Payload::StartAnew(true).encoded()));
        let mut seen = self.first;
        let too_old = seen.too_old.cancelled();
        let first = anew.into_iter().chain(seen.snapshot()).map(Ok);
        send_of(&self.subscription, first, too_old, out).await?;
        loop {
            tokio::select! {
                () = self.subscription.changed() => {}
                () = out.reset() => return Err(None),
            }
            let latest = self.subscription.latest().map_err(|end| Some(end.into()))?;
            let subscription = &self.subscription;
            if latest.follows(&seen) {
                // What it had is of no use any more.
                seen = latest;
                let too_old = seen.too_old.cancelled();
                send_of(subscription, seen.step().map(Ok), too_old, out).await?;
            } else {
                let way = way(&seen, &latest).await;
                let too_old = async {
                    tokio::select! {
                        () = seen.too_old.cancelled() => {}
                        () = latest.too_old.cancelled() => {}
                    }
                };
                send_of(subscription, way, too_old, out).await?;
                seen = latest;
            }
        }
    }
}

/// Sends `messages`, until the versions that they need are `too_old` (ruling M10-Q20) or the view
/// has ended: at once then, also in the middle of a message. Assumed, not recorded: an agent that gets
/// a status after half of one asks again, as after any other end (`agent.md` §11.4).
async fn send_of(
    subscription: &Subscription,
    mut messages: impl Iterator<Item = Latest<Message>>,
    too_old: impl Future<Output = ()>,
    out: &mut Out<'_>,
) -> Result<(), Option<Status>> {
    let slow = || Some(subscription.slow().into());
    let mut next = || {
        let message = messages.next().transpose().map_err(|_| slow())?;
        Ok::<_, Option<Status>>(
            message.map(|(index, payload)| [head(index, payload.len()), payload]),
        )
    };
    let all = async {
        let mut message = next()?;
        while message.is_some() {
            let mut part = out.part().await?;
            // Small messages share one.
            while let Some(left) = &mut message
                && part.take(left)
            {
                message = next()?;
            }
            out.send(part)?;
        }
        Ok(())
    };
    tokio::select! {
        biased;
        done = all => done,
        () = too_old => Err(slow()),
        end = subscription.ended() => Err(Some(end.into())),
    }
}

/// What a connection has room for in HTTP/2, which holds what it has not written yet: it counts only
/// the bytes of the messages, neither its own nor those that they are a part of.
// ruling: M10-Q22
pub(crate) fn room() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(ROOM))
}

/// Where the messages of a stream go.
pub(crate) struct Out<'a> {
    pub(crate) stream: &'a mut SendStream<Bytes>,
    /// That of its connection.
    pub(crate) room: &'a Arc<Semaphore>,
}

/// A copy of what goes out next, so that HTTP/2 never holds on to a view.
struct Part {
    bytes: Vec<u8>,
    most: usize,
    room: OwnedSemaphorePermit,
}

impl Part {
    /// Takes what it can of `message`; whether that was all.
    fn take(&mut self, message: &mut [Bytes; 2]) -> bool {
        for left in &mut *message {
            let fits = left.len().min(self.most - self.bytes.len());
            self.bytes.extend_from_slice(&left.split_to(fits));
        }
        message.iter().all(Bytes::is_empty)
    }
}

impl AsRef<[u8]> for Part {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Out<'_> {
    /// Waits until the client has reset the stream or is gone.
    async fn reset(&mut self) {
        drop(poll_fn(|cx| self.stream.poll_reset(cx)).await);
    }

    /// Waits until the client takes something more, and the connection has room for that.
    ///
    /// # Errors
    /// The end of the stream, if that takes longer than [`STALLED`]; `None` when the client is gone.
    async fn part(&mut self) -> Result<Part, Option<Status>> {
        let part = async {
            loop {
                self.stream.reserve_capacity(PART);
                if self.stream.capacity() == 0 {
                    let more = poll_fn(|cx| self.stream.poll_capacity(cx)).await;
                    // Neither an error nor a stream that is closed can be sent anything.
                    more.and_then(Result::ok).ok_or(None)?;
                }
                let window = self.stream.capacity().min(PART);
                let count = u32::try_from(window.max(FRAME)).unwrap_or(u32::MAX);
                let room = tokio::select! {
                    room = Arc::clone(self.room).acquire_many_owned(count) => room.map_err(|_| None)?,
                    () = self.reset() => return Err(None),
                };
                // The client can have taken some of the window back.
                let most = self.stream.capacity().min(window);
                if most > 0 {
                    let bytes = Vec::with_capacity(most);
                    return Ok(Part { bytes, most, room });
                }
            }
        };
        timeout(STALLED, part).await.map_err(|_| Some(anew()))?
    }

    fn send(&mut self, mut part: Part) -> Result<(), Option<Status>> {
        part.bytes.shrink_to_fit();
        let count = part.bytes.len().max(FRAME);
        drop(
            part.room
                .split(part.room.num_permits().saturating_sub(count)),
        );
        let sent = self.stream.send_data(Bytes::from_owner(part), false);
        // What is left of the window is for the other streams.
        self.stream.reserve_capacity(0);
        sent.map_err(|_| None)
    }
}
