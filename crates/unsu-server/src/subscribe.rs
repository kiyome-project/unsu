//! `Subscribe` (WIRE-001; `agent.md` §11; rulings M10-Q3, Q4, Q6, Q9, Q13, Q15 to Q17): the health
//! of a service as a stream of messages, on every server from its own state.
//!
//! Each stream sends the way from the version of its [view](crate::view) that it sent last to the
//! latest. It hands HTTP/2 only what the client has a window for, so a client that takes nothing
//! holds one old version and holds up nobody.

use std::future::poll_fn;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use h2::SendStream;
use tokio::time::timeout;
use unsu_rpc::subscribe::{Message as _, Payload, SubscribeRequest, head};

use crate::Server;
use crate::grpc_conn::{CHUNK, RESOURCE_EXHAUSTED, UNIMPLEMENTED, UNKNOWN};
use crate::view::{End, Latest, Message, Subscription, Version, way};

/// How long a client may take nothing while something waits for it (unsu value).
// ruling: M10-Q4
const STALLED: Duration = Duration::from_secs(60);

/// How long a client may wait for its first message or a status (unsu value): for one that never
/// comes an agent waits for ever, and says that the service has no instances (`agent.md` §11.4).
// ruling: M10-Q9
const FIRST: Duration = Duration::from_secs(5);

// The codes of agent.md §11.1, §11.3, §11.5.
const INVALID_ARGUMENT: u8 = 3;
const ABORTED: u8 = 10;
const UNAVAILABLE: u8 = 14;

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
    let subscription = timeout(FIRST, server.0.views.subscribe(&reader, service)).await;
    // unsu text
    let late = |_| (UNAVAILABLE, "this server is too busy".to_owned());
    let mut subscription = subscription.map_err(late)??;
    let first = subscription.latest()?;
    Ok(Stream {
        subscription,
        first,
        // ruling: M10-Q13: unsu never goes on from an index.
        anew: request.index != 0,
    })
}

impl Stream {
    /// Sends until something ends the stream; gives its status, `None` when the client is gone.
    pub(crate) async fn run(self, out: &mut SendStream<Bytes>) -> Option<Status> {
        self.send_all(out).await.err().flatten()
    }

    async fn send_all(mut self, out: &mut SendStream<Bytes>) -> Result<(), Option<Status>> {
        if self.anew {
            let anew = Payload::StartAnew(true).encoded();
            send(out, 0, anew).await?;
        }
        let mut seen = self.first;
        let too_old = seen.too_old.cancelled();
        send_of(&self.subscription, seen.snapshot().map(Ok), too_old, out).await?;
        loop {
            tokio::select! {
                () = self.subscription.changed() => {}
                _ = poll_fn(|cx| out.poll_reset(cx)) => return Err(None),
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
/// has ended.
async fn send_of(
    subscription: &Subscription,
    messages: impl Iterator<Item = Latest<Message>>,
    too_old: impl Future<Output = ()>,
    out: &mut SendStream<Bytes>,
) -> Result<(), Option<Status>> {
    let slow = || Some(subscription.slow().into());
    let all = async {
        for message in messages {
            if let Some(end) = subscription.ended() {
                return Err(Some(end.into()));
            }
            let (index, payload) = message.map_err(|_| slow())?;
            send(out, index, payload).await?;
        }
        Ok(())
    };
    tokio::select! {
        biased;
        done = all => done,
        () = too_old => Err(slow()),
    }
}

/// Sends one message, as fast as the client takes it.
///
/// # Errors
/// The end of the stream, if the client takes nothing for [`STALLED`]; `None` when it is gone.
async fn send(
    out: &mut SendStream<Bytes>,
    index: u64,
    payload: Bytes,
) -> Result<(), Option<Status>> {
    for mut left in [head(index, payload.len()), payload] {
        while !left.is_empty() {
            out.reserve_capacity(left.len().min(CHUNK));
            let given = timeout(STALLED, poll_fn(|cx| out.poll_capacity(cx))).await;
            let given = given.map_err(|_| Some(anew()))?;
            // Neither an error nor a stream that is closed can be sent anything.
            let given = given.and_then(Result::ok).ok_or(None)?;
            let part = left.split_to(given.min(left.len()));
            out.send_data(part, false).map_err(|_| None)?;
        }
    }
    Ok(())
}
