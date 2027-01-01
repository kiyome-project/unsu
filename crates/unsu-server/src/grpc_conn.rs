//! Internal gRPC on `0x08` and ALPN `consul/rpc-grpc` (`rpc.md` §8.2, §9.14; rulings M4c-Q138,
//! Q139): HTTP/2 with prior knowledge, serving `OperatorService/TransferLeader` and `Subscribe`
//! ([`crate::subscribe`]).

use std::future::{pending, poll_fn};
use std::net::SocketAddr;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use h2::Reason;
use h2::server::{Connection, SendResponse};
use h2::{Ping, PingPong, RecvStream};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode, Uri};
use kiyome_rpc::{BoxIo, Conn};
use percent_encoding::{AsciiSet, CONTROLS, percent_decode, utf8_percent_encode};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use unsu_rpc::subscribe::SUBSCRIBE;
use unsu_rpc::{FORWARDED, NO_LEADER, Route};

use crate::Server;
use crate::forward::Leader;
use crate::subscribe::{self, Out, PART, Place, Status, StreamLimits};
use crate::unread::{self, Unread, Watched};

/// `rpc.md` §5.1, §9.14.
pub(crate) const TRANSFER_LEADER: &str =
    "/hashicorp.consul.internal.operator.OperatorService/TransferLeader";

/// rpc.md §1: the internal gRPC type byte.
pub const RPC_GRPC: u8 = 0x08;

// The bounds of one connection.
/// Of all calls. An agent has all of its subscriptions on one connection (`agent.md` §11.2) and hears
/// nothing of one that HTTP/2 holds back, so there is room for those that its address may have, and
/// for as many refusals as may wait.
// ruling: M10-Q26
fn max_streams(limits: StreamLimits) -> u32 {
    u32::try_from(limits.of_one.saturating_add(unread::MOST)).unwrap_or(u32::MAX)
}
/// Of the calls other than `Subscribe`.
// ruling: M4c-Q138
const MAX_CALLS: usize = 16;
// ruling: M4c-Q138
const MAX_HEADER_LIST: u32 = 16 << 10;
const MAX_MESSAGE: usize = 4 << 10;

/// How often a client is asked whether it still reads, and how long it has to answer (unsu value).
// ruling: M10-Q12
const PING: Duration = Duration::from_secs(30);

/// The 5-byte prefix of a gRPC message: the compressed flag and the big-endian length
/// (`rpc.md` §8.2).
const PREFIX: usize = 5;

/// rpc.md §9.14: the success message, `success` true.
const SUCCESS: &[u8] = &[0, 0, 0, 0, 2, 0x08, 0x01];

// rpc.md §5.1, §9.14: 0 and 2; ruling: M4c-Q138: 8 and 12; M4c-Q146: 2 for unsu's own failures.
const OK: u8 = 0;
pub(crate) const UNKNOWN: u8 = 2;
pub(crate) const RESOURCE_EXHAUSTED: u8 = 8;
pub(crate) const UNIMPLEMENTED: u8 = 12;

/// rpc.md §5.1: what ends each reply.
const GRPC_STATUS: &str = "grpc-status";
const GRPC_MESSAGE: &str = "grpc-message";

// unsu text
const NO_REQUEST: &str = "no request message within the client timeout";

/// The most `TransferLeader` calls a follower relays at once (ruling M4c-Q147).
pub(crate) const RELAYS_MAX: usize = 4;

/// The authorities [`Server::grpc_authorities`] keeps.
// shortcut: a test hook, so only the latest are kept and nothing counts per peer; upgrade if
// anything other than tests reads it.
const AUTHORITIES_KEPT: usize = 64;

/// A call's answer: the response head, the body (one gRPC message or none), and the trailers.
/// No body and no trailers is a trailers-only reply (ruling M4c-Q138).
struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    trailers: Option<HeaderMap>,
}

/// `content-type` `application/grpc` (`rpc.md` §8.2).
fn grpc_head() -> HeaderMap {
    HeaderMap::from_iter([(CONTENT_TYPE, HeaderValue::from_static("application/grpc"))])
}

/// What gRPC percent-encodes in a `grpc-message`: all but visible ASCII and the space, and the
/// percent sign (gRPC over HTTP/2, `Status-Message`).
const STATUS_MESSAGE: &AsciiSet = &CONTROLS.add(b'%');

/// The most bytes of a `grpc-message`, encoded (unsu value): some hold what the client sent, and the
/// server keeps them until it reads.
// ruling: M10-Q25
const TEXT: usize = 1 << 10;

/// `grpc-status` and `grpc-message` (`rpc.md` §5.1), any text percent-encoded.
fn grpc_status(code: u8, text: &str) -> HeaderMap {
    let mut message = String::new();
    for c in text.chars() {
        let length = message.len();
        message.extend(utf8_percent_encode(
            c.encode_utf8(&mut [0; 4]),
            STATUS_MESSAGE,
        ));
        if message.len() > TEXT {
            message.truncate(length);
            break;
        }
    }
    let message = HeaderValue::from_str(&message).unwrap_or(HeaderValue::from_static(""));
    HeaderMap::from_iter([
        (
            HeaderName::from_static(GRPC_STATUS),
            HeaderValue::from(u16::from(code)),
        ),
        (HeaderName::from_static(GRPC_MESSAGE), message),
    ])
}

/// A trailers-only reply: one `HEADERS` frame with `END_STREAM` (ruling M4c-Q138).
fn refused(code: u8, message: &str) -> Answer {
    let mut headers = grpc_head();
    headers.extend(grpc_status(code, message));
    Answer {
        status: StatusCode::OK,
        headers,
        body: Bytes::new(),
        trailers: None,
    }
}

/// rpc.md §9.14: `HEADERS`, one `DATA`, then trailers with `grpc-status` 0 and an empty
/// `grpc-message`.
fn success() -> Answer {
    Answer {
        status: StatusCode::OK,
        headers: grpc_head(),
        body: Bytes::from_static(SUCCESS),
        trailers: Some(grpc_status(OK, "")),
    }
}

/// Waits until a PING, one each [`PING`], has no answer for as long: the client is dead, or takes
/// nothing from its socket.
async fn gone(ping: Option<PingPong>) {
    let Some(mut ping) = ping else {
        return pending().await;
    };
    loop {
        sleep(PING).await;
        // An error is the end of the connection, which `serve` sees.
        if timeout(PING, ping.ping(Ping::opaque())).await.is_err() {
            return;
        }
    }
}

/// Serves one `0x08` connection (ruling M4c-Q138): the preface within
/// `limits.rpc_handshake_timeout`, then calls until it is idle for `limits.rpc_client_timeout`.
pub(crate) async fn serve_grpc(server: Server, conn: Conn<Route>) {
    let handshake = server.0.config.limits.rpc_handshake_timeout;
    let peer = conn.peer;
    let mut builder = h2::server::Builder::new();
    builder
        .max_concurrent_streams(max_streams(server.0.subscribers.limits))
        .max_send_buffer_size(PART)
        .max_header_list_size(MAX_HEADER_LIST);
    let unread = Arc::new(Unread::default());
    let io = Watched::new(conn.io, Arc::clone(&unread));
    let mut h2 = match timeout(handshake, builder.handshake::<_, Bytes>(io)).await {
        Ok(Ok(h2)) => h2,
        Ok(Err(e)) => return tracing::debug!("gRPC connection from {peer}: {e}"),
        // unsu text
        Err(_) => return tracing::debug!("gRPC connection from {peer}: no preface in time"),
    };
    unread.limit(true);
    tokio::select! {
        // unsu text
        () = gone(h2.ping_pong()) => tracing::debug!("gRPC connection from {peer}: no PONG in time"),
        () = serve(&server, peer, &conn.draining, &unread, h2) => {}
    }
}

/// Serves the calls of a connection until it ends.
async fn serve(
    server: &Server,
    peer: SocketAddr,
    stops: &CancellationToken,
    unread: &Arc<Unread>,
    mut h2: Connection<Watched, Bytes>,
) {
    let idle = server.0.config.limits.rpc_client_timeout;
    // Dropped with the connection, so no call outlives it.
    let mut calls = JoinSet::new();
    let (room, others) = (subscribe::room(), Arc::new(Semaphore::new(MAX_CALLS)));
    let mut draining = false;
    loop {
        let accept = poll_fn(|cx| {
            loop {
                let next = h2.poll_accept(cx);
                if next.is_ready() || !unread.go_on() {
                    return next;
                }
            }
        });
        let next = tokio::select! {
            next = timeout(idle, accept) => next,
            // Its memory goes only then.
            Some(_) = calls.join_next() => continue,
            () = stops.cancelled(), if !draining => {
                h2.graceful_shutdown();
                draining = true;
                continue;
            }
        };
        match next {
            Ok(Some(Ok((request, respond)))) => {
                let (head, body) = request.into_parts();
                note_authority(server, &head.uri);
                let unread = Arc::clone(unread);
                match head.uri.path() {
                    SUBSCRIBE => match server.0.subscribers.place(peer.ip()) {
                        Ok(place) => calls.spawn(subscribe(
                            server.clone(),
                            place,
                            Arc::clone(&room),
                            stops.clone(),
                            unread,
                            body,
                            respond,
                        )),
                        Err(status) => calls.spawn(refuse(unread, respond, status)),
                    },
                    TRANSFER_LEADER => {
                        if let Ok(place) = Arc::clone(&others).try_acquire_owned() {
                            calls.spawn(call(server.clone(), place, unread, body, respond))
                        } else {
                            // unsu text
                            let text =
                                format!("more than {MAX_CALLS} calls at once on this connection");
                            calls.spawn(refuse(unread, respond, (RESOURCE_EXHAUSTED, text)))
                        }
                    }
                    path => {
                        // unsu text
                        let text = format!("unknown method {path}");
                        calls.spawn(refuse(unread, respond, (UNIMPLEMENTED, text)))
                    }
                };
            }
            Ok(Some(Err(e))) => {
                // `h2` counts the calls whose message comes more than 5 s after their refusal (or
                // after 8192 further refusals), for as long as the connection is there: a bound for
                // hostile clients, which takes the subscriptions along (ruling M10-Q27). It gives the
                // same reason for many cancelled calls and many small DATA frames.
                if e.is_library()
                    && e.reason() == Some(Reason::ENHANCE_YOUR_CALM)
                    && let Some(left_out) = server.0.subscribers.ended.due()
                {
                    // unsu text
                    tracing::warn!(%peer, left_out, "a connection was ended, with all of its subscriptions, as its client asked too much: {e}");
                }
                tracing::debug!("gRPC connection from {peer}: {e}");
                break;
            }
            Ok(None) => break,
            // Not idle while a call runs.
            Err(_) if h2.has_streams() => {}
            // unsu text
            Err(_) => return tracing::debug!("gRPC connection from {peer}: idle"),
        }
    }
    unread.limit(false);
    if let Err(e) = poll_fn(|cx| h2.poll_closed(cx)).await {
        tracing::debug!("gRPC connection from {peer}: {e}");
    }
}

/// Keeps the `:authority` of a call for [`Server::grpc_authorities`].
fn note_authority(server: &Server, uri: &Uri) {
    let authority = uri.authority().map_or("", |a| a.as_str()).to_owned();
    let seen = &server.0.grpc_authorities;
    let mut seen = seen.lock().unwrap_or_else(PoisonError::into_inner);
    if seen.len() >= AUTHORITIES_KEPT {
        seen.remove(0);
    }
    seen.push(authority);
}

/// Counts the refusal of a call, before more is read, and gives what sends it. There can be one for
/// each stream, so that is small: it does not keep the text, which can have the path of the client.
fn refuse(
    unread: Arc<Unread>,
    mut respond: SendResponse<Bytes>,
    (code, text): Status,
) -> impl Future<Output = ()> + Send {
    drop(unread.add(respond.stream_id().as_u32()));
    let answer = refused(code, &text);
    async move {
        if let Err(e) = send(&unread, &mut respond, answer).await {
            tracing::debug!("gRPC reply: {e}");
        }
    }
}

/// Answers one `TransferLeader`, which has a `place` among [`MAX_CALLS`]; a client that resets the
/// stream drops it, and with it any heartbeat pause (ruling M4c-Q139).
async fn call(
    server: Server,
    place: OwnedSemaphorePermit,
    unread: Arc<Unread>,
    body: RecvStream,
    mut respond: SendResponse<Bytes>,
) {
    let answer = tokio::select! {
        answer = answer(&server, body) => answer,
        _ = poll_fn(|cx| respond.poll_reset(cx)) => return,
    };
    drop(place);
    if let Err(e) = send(&unread, &mut respond, answer).await {
        tracing::debug!("gRPC reply: {e}");
    }
}

/// Serves one `Subscribe` until it ends, the client resets it or the listener stops. One that is
/// refused keeps its place until the client has taken that: as long it has its memory too.
async fn subscribe(
    server: Server,
    _place: Place,
    room: Arc<Semaphore>,
    draining: CancellationToken,
    unread: Arc<Unread>,
    body: RecvStream,
    mut respond: SendResponse<Bytes>,
) {
    let begun = async {
        let idle = server.0.config.limits.rpc_client_timeout;
        let message = timeout(idle, read_message(body)).await;
        // ruling: M4c-Q146: status 2, unsu text.
        let message = message.unwrap_or_else(|_| Err((UNKNOWN, NO_REQUEST.to_owned())))?;
        let stream = subscribe::begin(&server, payload(&message)).await?;
        Ok(stream)
    };
    let begun = tokio::select! {
        begun = begun => begun,
        () = draining.cancelled() => Err(subscribe::stopping()),
        _ = poll_fn(|cx| respond.poll_reset(cx)) => return,
    };
    let ended = match begun {
        Err((code, text)) => send(&unread, &mut respond, refused(code, &text)).await,
        Ok(stream) => {
            let mut response = Response::new(());
            *response.headers_mut() = grpc_head();
            async {
                let mut out = respond.send_response(response, false)?;
                let mut to = Out {
                    stream: &mut out,
                    room: &room,
                };
                let end = tokio::select! {
                    end = stream.run(&mut to) => end,
                    () = draining.cancelled() => Some(subscribe::stopping()),
                };
                let Some((code, text)) = end else {
                    return Ok(());
                };
                out.send_trailers(grpc_status(code, &text))
            }
            .await
        }
    };
    if let Err(e) = ended {
        tracing::debug!("gRPC reply: {e}");
    }
}

/// Sends the answer `a`. A refusal is done when the client has taken it from its socket, or has reset
/// the stream.
async fn send(
    unread: &Unread,
    respond: &mut SendResponse<Bytes>,
    a: Answer,
) -> Result<(), h2::Error> {
    let mut response = Response::new(());
    *response.status_mut() = a.status;
    *response.headers_mut() = a.headers;
    let Some(trailers) = a.trailers else {
        let id = respond.stream_id().as_u32();
        let taken = unread.add(id);
        let sent = async {
            let mut stream = respond.send_response(response, true)?;
            tokio::select! {
                _ = taken => {}
                _ = poll_fn(|cx| stream.poll_reset(cx)) => {}
            }
            Ok(())
        }
        .await;
        unread.remove(id);
        return sent;
    };
    let mut stream = respond.send_response(response, false)?;
    stream.send_data(a.body, false)?;
    stream.send_trailers(trailers)
}

async fn answer(server: &Server, body: RecvStream) -> Answer {
    let idle = server.0.config.limits.rpc_client_timeout;
    let message = match timeout(idle, read_message(body)).await {
        Ok(Ok(message)) => message,
        Ok(Err((code, text))) => return refused(code, &text),
        // ruling: M4c-Q146: status 2, unsu text.
        Err(_) => return refused(UNKNOWN, NO_REQUEST),
    };
    let Some(id) = payload(&message).and_then(transfer_id) else {
        // ruling: M4c-Q146: status 2, unsu text.
        return refused(UNKNOWN, "malformed TransferLeader request");
    };
    match server.transfer_leadership(Some(&id)).await {
        Ok(()) => success(),
        // ruling: M4c-Q146: status 2.
        Err(text) => refused(UNKNOWN, &text),
    }
}

impl Server {
    /// Moves the leadership to the server with the node ID `id`, or without one to a server that
    /// the leader picks, as gRPC `TransferLeader` does (`rpc.md` §5.1, §9.14). A follower relays
    /// to the leader. Dropping the future ends the transfer.
    ///
    /// # Errors
    /// The `grpc-message` that a client on `0x08` reads.
    pub async fn transfer_leadership(&self, id: Option<&str>) -> Result<(), String> {
        // ruling: M4c-Q138: held as a write (Q61).
        let hold = self.0.config.performance.rpc_hold_timeout;
        let leader = if self.cools_down() {
            // A transfer often fails because no quorum answers, and such a leader counts as none
            // (ruling M5-Q38). It refuses the next one at once all the same.
            Some(Leader::Me)
        } else {
            self.await_leader(hold).await
        };
        let leader = match leader {
            // rpc.md §9.3
            None => return Err(NO_LEADER.to_owned()),
            Some(Leader::Me) => return self.transfer_leader(id).await,
            Some(Leader::Other(leader)) => leader,
        };
        // ruling: M4c-Q147: refused at once beyond the bound.
        let Ok(_relay) = Arc::clone(&self.0.grpc_relays).try_acquire_owned() else {
            // unsu text
            return Err("too many leadership transfers in flight".to_owned());
        };
        // The leader's own bound (its hold, then the transfer), plus
        // one `rpc_client_timeout` for the exchange; same config on every server assumed.
        let deadline = hold
            .saturating_add(self.longest_transfer())
            .saturating_add(self.0.config.limits.rpc_client_timeout);
        // Not for a named target as other calls are (ruling M4d-Q118): it writes nothing, and
        // it is the way out for a leader that lost its group ID (ruling M4d-Q95).
        let ask = async {
            let io = self.0.forward.dial(&leader.addr, RPC_GRPC).await;
            transfer_over(io.map_err(|e| e.to_string())?, id).await
        };
        // ruling: M4c-Q146: the msgpack-RPC prefix of rpc.md §9.4, reused; unsu text.
        let answer = timeout(deadline, ask).await;
        let answer = answer.unwrap_or_else(|_| Err("no reply within the timeout".to_owned()));
        answer.unwrap_or_else(|e| Err(format!("{FORWARDED}{e}")))
    }
}

/// Asks the server at the other end of `io`, a new connection of the type [`RPC_GRPC`], for
/// `TransferLeader`, as [`Server::transfer_leadership`] does it. The inner error is the server's.
///
/// # Errors
/// Why no answer came; the server may have done it.
pub async fn transfer_over(io: BoxIo, id: Option<&str>) -> Result<Result<(), String>, String> {
    let message = transfer_message(id.unwrap_or_default());
    relay(io, message).await.map_err(|e| e.to_string())
}

/// The request's one gRPC message, prefix included, of at most [`MAX_MESSAGE`] bytes
/// (ruling M4c-Q138); the refusal's code and text otherwise.
async fn read_message(mut body: RecvStream) -> Result<Vec<u8>, (u8, String)> {
    // ruling: M4c-Q146: status 2.
    let failed = |e: h2::Error| (UNKNOWN, e.to_string());
    let mut message = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk.map_err(failed)?;
        body.flow_control()
            .release_capacity(chunk.len())
            .map_err(failed)?;
        message.extend_from_slice(&chunk);
        let announced = message.get(1..PREFIX).map_or(0, |len| {
            u32::from_be_bytes(len.try_into().unwrap_or_default()) as usize
        });
        if message.len() > PREFIX + MAX_MESSAGE || announced > MAX_MESSAGE {
            // ruling: M4c-Q146: unsu text; the limit counts the payload.
            let text = format!("request message larger than {MAX_MESSAGE} bytes");
            return Err((RESOURCE_EXHAUSTED, text));
        }
    }
    Ok(message)
}

/// An uncompressed message's payload, when the prefix announces its length (`rpc.md` §8.2).
fn payload(message: &[u8]) -> Option<&[u8]> {
    let (head, payload) = message.split_at_checked(PREFIX)?;
    let [0, len @ ..] = head else {
        return None;
    };
    let len = u32::from_be_bytes(len.try_into().ok()?);
    (usize::try_from(len).ok()? == payload.len()).then_some(payload)
}

/// The `ID` of an uncompressed `TransferLeaderRequest` message after its prefix (`rpc.md`
/// §5.1: field 1, tag `0a`), `""` when absent; `None` when malformed.
fn transfer_id(proto: &[u8]) -> Option<String> {
    let [0x0a, rest @ ..] = proto else {
        return proto.is_empty().then(String::new);
    };
    let (len, rest) = varint(rest)?;
    (rest.len() == len).then(|| String::from_utf8(rest.to_vec()).ok())?
}

/// A protobuf varint of at most 4 bytes, enough for any length within [`MAX_MESSAGE`], and
/// the bytes after it.
fn varint(b: &[u8]) -> Option<(usize, &[u8])> {
    let mut n = 0;
    for (i, byte) in b.iter().enumerate().take(4) {
        n |= usize::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return Some((n, b.get(i + 1..)?));
        }
    }
    None
}

/// The gRPC message of a `TransferLeaderRequest` for `id` (`rpc.md` §5.1, §8.2), what
/// [`payload`] and [`transfer_id`] read; without the field when `id` is empty.
fn transfer_message(id: &str) -> Vec<u8> {
    let mut proto = Vec::new();
    if !id.is_empty() {
        proto.push(0x0a);
        let mut len = id.len();
        while len > 0x7f {
            proto.push(0x80 | len.to_le_bytes()[0]);
            len >>= 7;
        }
        proto.push(len.to_le_bytes()[0]);
        proto.extend_from_slice(id.as_bytes());
    }
    let len = u32::try_from(proto.len()).unwrap_or(u32::MAX);
    [&[0][..], &len.to_be_bytes(), &proto].concat()
}

/// Sends `message` on `io`, a new `0x08` connection, with `:authority` `leader`, and gives back its
/// answer: `Err` with the `grpc-message` unless `grpc-status` is 0 (`rpc.md` §9.14).
async fn relay(
    io: BoxIo,
    message: Vec<u8>,
) -> Result<Result<(), String>, Box<dyn std::error::Error + Send + Sync>> {
    let (send, conn) = h2::client::handshake(io).await?;
    let _conn = AbortOnDropHandle::new(tokio::spawn(conn));
    let request = Request::post(format!("http://leader{TRANSFER_LEADER}"))
        .header(CONTENT_TYPE, "application/grpc")
        .header("te", "trailers")
        .body(())?;
    // Kept until the reply is read.
    let (response, mut stream) = send.ready().await?.send_request(request, false)?;
    stream.send_data(Bytes::from(message), true)?;
    let (head, mut body) = response.await?.into_parts();
    let mut read = 0;
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        body.flow_control().release_capacity(chunk.len())?;
        read += chunk.len();
        if read > PREFIX + MAX_MESSAGE {
            // unsu text
            return Err("the leader's reply is too large".into());
        }
    }
    // A trailers-only reply has them in its head.
    let end = body.trailers().await?.unwrap_or(head.headers);
    // unsu text
    let status = end.get(GRPC_STATUS).ok_or("no grpc-status in the reply")?;
    if status == "0" {
        return Ok(Ok(()));
    }
    let text = end.get(GRPC_MESSAGE).map_or(&b""[..], |m| m.as_bytes());
    Ok(Err(percent_decode(text).decode_utf8_lossy().into_owned()))
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Waker};

    use serde_json::json;
    use tokio::io::{
        AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, DuplexStream, ReadBuf,
    };
    use tokio::sync::oneshot;
    use unsu_rpc::subscribe::{Message as _, Named, SubscribeRequest};
    use unsu_structs::RegisterRequest;

    use super::*;
    use crate::support::{self, Cluster, Opts, addr, enc, rpc, within};

    /// Whether a client reads nothing, and what wakes it when it does again.
    #[derive(Default)]
    struct Ears {
        deaf: AtomicBool,
        waker: Mutex<Option<Waker>>,
    }

    /// A socket that nobody reads while its client is deaf.
    struct Deaf {
        io: DuplexStream,
        ears: Arc<Ears>,
    }

    impl AsyncRead for Deaf {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if self.ears.deaf.load(Ordering::Relaxed) {
                *self.ears.waker.lock().unwrap() = Some(cx.waker().clone());
                return Poll::Pending;
            }
            Pin::new(&mut self.io).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for Deaf {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.io).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.io).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.io).poll_shutdown(cx)
        }
    }

    /// A connection through a pipe of 1 KiB, whose client can stop to read it.
    struct Client {
        send: h2::client::SendRequest<Bytes>,
        ears: Arc<Ears>,
        /// Gives all streams a window of 1 MiB.
        open: Option<oneshot::Sender<()>>,
        serving: tokio::task::JoinHandle<()>,
    }

    type Answered = (Response<RecvStream>, h2::SendStream<Bytes>);

    impl Client {
        async fn connect(server: &Server, window: u32) -> support::Result<Self> {
            Self::through(tokio::io::duplex(1 << 10), server, window).await
        }

        /// Through a line that takes 64 KiB each 10 ms on the way to the client.
        async fn on_a_line(server: &Server, window: u32) -> support::Result<Self> {
            let (io, near) = tokio::io::duplex(64 << 10);
            let (far, client) = tokio::io::duplex(64 << 10);
            let (mut near_read, mut near_write) = tokio::io::split(near);
            let (mut far_read, mut far_write) = tokio::io::split(far);
            tokio::spawn(async move { tokio::io::copy(&mut far_read, &mut near_write).await });
            tokio::spawn(async move {
                let mut some = vec![0; 64 << 10];
                while let Ok(n @ 1..) = near_read.read(&mut some).await {
                    far_write.write_all(&some[..n]).await?;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                io::Result::Ok(())
            });
            Self::through((io, client), server, window).await
        }

        async fn through(
            (io, client): (DuplexStream, DuplexStream),
            server: &Server,
            window: u32,
        ) -> support::Result<Self> {
            let conn = Conn {
                route: Route::Grpc,
                io: Box::new(io),
                peer: "192.0.2.7:1".parse()?,
                tls: None,
                draining: CancellationToken::new(),
            };
            let serving = tokio::spawn(serve_grpc(server.clone(), conn));
            let ears = Arc::<Ears>::default();
            let io = Deaf {
                io: client,
                ears: Arc::clone(&ears),
            };
            let mut builder = h2::client::Builder::new();
            builder
                .initial_window_size(window)
                .initial_connection_window_size(1 << 30)
                .initial_max_send_streams(max_streams(StreamLimits::default()) as usize);
            let (send, mut conn) = builder.handshake(io).await?;
            let (open, opened) = oneshot::channel();
            tokio::spawn(async move {
                tokio::select! {
                    done = &mut conn => return done,
                    Ok(()) = opened => conn.set_initial_window_size(1 << 20)?,
                }
                conn.await
            });
            Ok(Self {
                send,
                ears,
                open: Some(open),
                serving,
            })
        }

        async fn subscribe(&mut self, name: &str) -> support::Result<Answered> {
            let request = SubscribeRequest {
                topic: 1,
                one: Some(Named { key: name.into() }),
                ..SubscribeRequest::default()
            };
            let request = request.encode_to_vec();
            let length = u32::try_from(request.len())?.to_be_bytes();
            let message = [&[0][..], &length, &request].concat();
            let path = format!("http://s{SUBSCRIBE}");
            let request = Request::post(path).body(())?;
            let (answer, mut stream) = self.send.send_request(request, false)?;
            stream.send_data(message.into(), true)?;
            Ok((answer.await?, stream))
        }

        /// Calls a method that there is not.
        fn call(&mut self, path: &str) -> h2::client::ResponseFuture {
            let request = Request::post(format!("http://s/{path}")).body(()).unwrap();
            self.send.send_request(request, true).unwrap().0
        }

        fn stop_reading(&self) {
            self.ears.deaf.store(true, Ordering::Relaxed);
        }

        fn read_again(&self) {
            self.ears.deaf.store(false, Ordering::Relaxed);
            if let Some(waker) = self.ears.waker.lock().unwrap().take() {
                waker.wake();
            }
        }
    }

    /// Registers an instance with a check that says `bytes` bytes, or without a check.
    async fn register(name: &str, id: &str, port: u16, bytes: usize) -> support::Result {
        let mut request = json!({"Node": name, "Address": "192.0.2.1",
            "Service": {"ID": id, "Service": name, "Port": port}});
        if bytes > 0 {
            request["Check"] = json!({"Node": name, "CheckID": id, "ServiceID": id,
                "Output": "x".repeat(bytes)});
        }
        let request: RegisterRequest = serde_json::from_value(request)?;
        rpc(&addr(1), "Catalog.Register", &enc(&request)).await?;
        Ok(())
    }

    /// Runs `test` with a server that leads.
    fn at_a_server<F: Future<Output = support::Result> + 'static>(
        test: impl FnOnce(Server) -> F + 'static,
    ) {
        let mut sim = support::sim(300);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            test(c.server(1).unwrap()).await
        });
        sim.run().unwrap();
    }

    /// The memory of this process that is no file, in bytes.
    fn memory() -> usize {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find_map(|l| l.strip_prefix("RssAnon:"));
        let kib = line.unwrap().trim().trim_end_matches(" kB");
        kib.parse::<usize>().unwrap() << 10
    }

    // req: WIRE-001, ARC-6
    #[test]
    fn streams_cost_little_when_nobody_reads_the_socket() {
        // ruling: M10-Q22
        at_a_server(async |server| {
            for i in 0..400 {
                register("web", &format!("a{i}"), 1, 0).await?;
            }
            let mut client = Client::connect(&server, 0).await?;
            let mut streams = Vec::new();
            for _ in 0..1000 {
                streams.push(client.subscribe("web").await?);
            }
            let before = memory();
            client.stop_reading();
            client.open.take().unwrap().send(()).unwrap();
            tokio::time::sleep(Duration::from_secs(25)).await;
            // 256 KiB that wait, and what HTTP/2 has for itself.
            let more = memory().saturating_sub(before);
            assert!(more < 8 << 20, "{more}");
            Ok(())
        });
    }

    /// Sends `calls` on a connection of its own, without `h2`, and reads nothing: the
    /// client's end, and what serves the other.
    async fn refused_unread(
        server: &Server,
        calls: &[u8],
    ) -> support::Result<(DuplexStream, tokio::task::JoinHandle<()>)> {
        let (io, mut client) = tokio::io::duplex(1 << 10);
        let conn = Conn {
            route: Route::Grpc,
            io: Box::new(io),
            peer: "192.0.2.7:1".parse()?,
            tls: None,
            draining: CancellationToken::new(),
        };
        let serving = tokio::spawn(serve_grpc(server.clone(), conn));
        // The server does not take all of it.
        drop(timeout(Duration::from_secs(1), client.write_all(calls)).await);
        Ok((client, serving))
    }

    // req: WIRE-007, ARC-6
    #[test]
    fn who_reads_no_refusal_costs_little() {
        // ruling: M10-Q25. Paths of 15,500 bytes, once of 4 bytes for each character.
        let paths = [
            (max_streams(StreamLimits::default()), "/x".to_owned()),
            (250, "x".repeat(15_500)),
            (250, "\u{1f980}".repeat(3875)),
        ];
        at_a_server(async |server| {
            for (n, path) in paths {
                let calls = support::calls(n, format!("/{path}").as_bytes());
                let before = memory();
                let mut all = Vec::new();
                for _ in 0..10 {
                    all.push(refused_unread(&server, &calls).await?);
                }
                let more = memory().saturating_sub(before);
                assert!(more < 16 << 20, "{n}: {more}");
                // The PING ends them.
                within(2 * PING, "the end of the connections", || {
                    all.iter().all(|(_, serving)| serving.is_finished())
                })
                .await?;
            }
            Ok(())
        });
    }

    // req: WIRE-007, ARC-6
    #[test]
    fn a_refusal_counts_before_its_task_runs() {
        at_a_server(async |server| {
            let calls = support::calls(4096, b"/x");
            // As many bytes fit in as the server took out.
            let (io, mut client) = tokio::io::duplex(calls.len());
            client.write_all(&calls).await?;
            let unread = Arc::new(Unread::default());
            let io = Watched::new(Box::new(io), Arc::clone(&unread));
            let mut builder = h2::server::Builder::new();
            builder.max_concurrent_streams(max_streams(StreamLimits::default()));
            let h2 = builder.handshake::<_, Bytes>(io).await?;
            unread.limit(true);
            let (peer, stops) = ("192.0.2.7:1".parse()?, CancellationToken::new());
            let mut serving = Box::pin(serve(&server, peer, &stops, &unread, h2));
            poll_fn(|cx| {
                assert!(serving.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let mut waits = Context::from_waker(Waker::noop());
            let Poll::Ready(taken) = Pin::new(&mut client).poll_write(&mut waits, &calls) else {
                panic!("nothing was read");
            };
            let taken = taken?;
            assert!(taken < calls.len() / 2, "{taken} of {}", calls.len());
            Ok(())
        });
    }

    // req: WIRE-001, WIRE-007
    #[test]
    fn a_connection_takes_all_streams_of_an_address() {
        // ruling: M10-Q26
        at_a_server(async |server| {
            let mut client = Client::connect(&server, 1 << 20).await?;
            let most = StreamLimits::default().of_one;
            let mut streams = Vec::new();
            let mut open = async |client: &mut Client| -> support::Result<Option<String>> {
                let (answer, stream) =
                    timeout(Duration::from_secs(5), client.subscribe("web")).await??;
                let status = answer.headers().get(GRPC_STATUS);
                let status = status.map(|s| s.to_str().map(str::to_owned)).transpose()?;
                if status.is_none() {
                    streams.push((answer, stream));
                }
                Ok(status)
            };
            for i in 0..most {
                assert_eq!(open(&mut client).await?, None, "{i}");
            }
            // More than may wait, all at once: an answer for each, and none without one.
            for _ in 0..200 {
                assert_eq!(open(&mut client).await?.as_deref(), Some("14"));
            }
            let calls: Vec<_> = (0..1000).map(|_| client.call("x")).collect();
            for answer in calls {
                let answer = timeout(Duration::from_secs(5), answer).await??;
                assert_eq!(answer.headers()[GRPC_STATUS], "12");
            }
            // A second connection of the address has no places of its own.
            let mut second = Client::connect(&server, 1 << 20).await?;
            assert_eq!(open(&mut second).await?.as_deref(), Some("14"));
            Ok(())
        });
    }

    // req: WIRE-007
    #[test]
    fn a_connection_that_http2_ends_for_its_refusals_is_in_the_log() {
        // ruling: M10-Q27
        const ENDED: &str = "its client asked too much";
        let logs = support::capture::Logs::default();
        let seen = logs.clone();
        let test = async move |server: Server| {
            const CALLS: u32 = 1100;
            let mut calls = support::calls(CALLS, b"/x");
            let frames = &mut calls[33..]; // after the preface and SETTINGS
            for frame in frames.chunks_exact_mut(frames.len() / CALLS as usize) {
                frame[4] = 4; // END_HEADERS alone: the message is still to come
            }
            let mut clients = Vec::new();
            for _ in 0..2 {
                let (io, client) = tokio::io::duplex(1 << 20);
                let conn = Conn {
                    route: Route::Grpc,
                    io: Box::new(io),
                    peer: "192.0.2.7:1".parse()?,
                    tls: None,
                    draining: CancellationToken::new(),
                };
                let serving = tokio::spawn(serve_grpc(server.clone(), conn));
                let (mut read, mut write) = tokio::io::split(client);
                tokio::spawn(
                    async move { tokio::io::copy(&mut read, &mut tokio::io::sink()).await },
                );
                write.write_all(&calls).await?;
                clients.push((write, serving));
            }
            // `h2` knows a stream for 5 s after its end, by the clock of the system.
            tokio::time::sleep(Duration::from_secs(1)).await;
            std::thread::sleep(Duration::from_secs(6));
            for (write, _) in &mut clients {
                for i in 0..CALLS {
                    let data = [&[0, 0, 1, 0, 1][..], &(2 * i + 1).to_be_bytes(), &[0]].concat();
                    if write.write_all(&data).await.is_err() {
                        break;
                    }
                }
            }
            for (_, serving) in &mut clients {
                timeout(Duration::from_secs(5), serving).await??;
            }
            assert_eq!(seen.count(tracing::Level::WARN, ENDED), 1);
            Ok(())
        };
        tracing::subscriber::with_default(logs, || at_a_server(test));
    }

    // req: WIRE-007, WIRE-001
    #[test]
    fn who_reads_its_refusals_keeps_its_connection() {
        // rulings: M10-Q9, Q25
        at_a_server(async |server| {
            let mut client = Client::connect(&server, 1 << 20).await?;
            let refused = async |answer: h2::client::ResponseFuture| -> support::Result {
                let answer = timeout(Duration::from_secs(5), answer).await??;
                assert_eq!(answer.headers()[GRPC_STATUS], "12");
                Ok(())
            };
            // Those that the client resets before they are on their way do not count any more. With
            // these texts, each another one, only some 20 are.
            client.stop_reading();
            for i in 0..40 {
                let path = format!("{i:0>TEXT$}");
                let calls: Vec<_> = (0..MAX_CALLS)
                    .map(|j| client.call(&format!("{j}{path}")))
                    .collect();
                tokio::time::sleep(Duration::from_millis(100)).await;
                drop(calls);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            client.read_again();
            for _ in 0..5 {
                let calls: Vec<_> = (0..200).map(|_| client.call("x")).collect();
                for answer in calls {
                    refused(answer).await?;
                }
            }
            // All at once, and then one more: reading goes on after a pause.
            client.stop_reading();
            let calls: Vec<_> = (0..3000).map(|_| client.call("x")).collect();
            tokio::time::sleep(Duration::from_secs(5)).await;
            client.read_again();
            for answer in calls {
                refused(answer).await?;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            refused(client.call("x")).await?;
            client.subscribe("web").await?;
            assert!(!client.serving.is_finished());
            Ok(())
        });
    }

    // req: WIRE-007, WIRE-001, STS-5
    #[test]
    fn refusals_end_no_connection_whose_line_is_busy() {
        // ruling: M10-Q25
        at_a_server(async |server| {
            const SIZE: usize = 2 << 20;
            for id in ["a", "b", "c", "d"] {
                register("web", id, 1, SIZE).await?;
            }
            for n in [257, 300, 1000] {
                let mut client = Client::on_a_line(&server, 1 << 20).await?;
                let mut snapshots = JoinSet::new();
                for _ in 0..21 {
                    let (mut web, _send) = client.subscribe("web").await?;
                    snapshots.spawn(async move {
                        let mut got = 0;
                        while got < 4 * SIZE {
                            let chunk = web.body_mut().data().await.unwrap().unwrap();
                            let window = web.body_mut().flow_control();
                            window.release_capacity(chunk.len()).unwrap();
                            got += chunk.len();
                        }
                    });
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                let calls: Vec<_> = (0..n).map(|_| client.call("x")).collect();
                for answer in calls {
                    let answer = timeout(Duration::from_secs(5), answer).await??;
                    assert_eq!(answer.headers()[GRPC_STATUS], "12");
                }
                assert_eq!(snapshots.len(), 21);
                while let Some(whole) = snapshots.join_next().await {
                    whole?;
                }
                assert!(!client.serving.is_finished());
            }
            Ok(())
        });
    }

    // req: WIRE-001, STS-5, ARC-6
    #[test]
    fn who_reads_nothing_from_its_socket_is_cut_off() {
        at_a_server(async |server| {
            register("web", "a", 1, 1 << 20).await?;
            let mut client = Client::connect(&server, 1 << 20).await?;
            // One without a word to say keeps the connection from being idle.
            let _db = client.subscribe("db").await?;
            let (_web, mut web) = client.subscribe("web").await?;
            client.stop_reading();
            tokio::time::sleep(Duration::from_secs(1)).await;
            web.send_reset(Reason::CANCEL);
            let open = || server.subscriptions();
            // ruling: M10-Q22: nothing in HTTP/2 holds on to a view.
            within(Duration::from_secs(1), "the end of the stream", || {
                open().views == 1 && open().bytes < 10_000
            })
            .await?;
            assert_eq!(open().old_bytes, 0);
            within(2 * PING, "the end of the connection", || {
                client.serving.is_finished()
            })
            .await?;
            within(Duration::from_secs(1), "the end of the bytes", || {
                (open().bytes, open().old_bytes) == (0, 0)
            })
            .await
        });
    }

    // req: WIRE-001, STS-5, ARC-6
    #[test]
    fn who_does_not_read_ends_nobody_else() {
        // ruling: M10-Q22: more connections than the shares have room for the instance.
        at_a_server(async |server| {
            register("big", "a", 0, 3 << 20).await?;
            register("db", "a", 0, 100 << 10).await?;
            let mut honest = Client::connect(&server, 1 << 20).await?;
            let (mut db, _send) = honest.subscribe("db").await?;
            let mut reads = async |least: usize| -> support::Result {
                let mut got = 0;
                while got < least {
                    let chunk = timeout(Duration::from_secs(1), db.body_mut().data()).await?;
                    let chunk = chunk.ok_or("the end")??;
                    db.body_mut().flow_control().release_capacity(chunk.len())?;
                    got += chunk.len();
                }
                Ok(())
            };
            reads(100 << 10).await?;
            let quiet = server.subscriptions();
            let mut deaf = Vec::new();
            for port in 1..=70 {
                let mut client = Client::connect(&server, 1 << 20).await?;
                let (_, mut stream) = client.subscribe("big").await?;
                client.stop_reading();
                tokio::time::sleep(Duration::from_millis(20)).await;
                // The second half leaves an old version too.
                if port > 35 {
                    register("big", "a", port, 3 << 20).await?;
                }
                stream.send_reset(Reason::CANCEL);
                deaf.push(client);
            }
            within(Duration::from_secs(1), "the end of the streams", || {
                server.subscriptions() == quiet
            })
            .await?;
            assert!(deaf.iter().all(|client| !client.serving.is_finished()));
            // Two versions behind, and one of 3 MiB.
            register("db", "a", 1, 100 << 10).await?;
            tokio::time::sleep(Duration::from_millis(50)).await;
            register("db", "a", 2, 100 << 10).await?;
            tokio::time::sleep(Duration::from_millis(90)).await;
            reads(200 << 10).await?;
            register("db", "a", 3, 3 << 20).await?;
            reads(3 << 20).await?;
            Client::connect(&server, 1 << 20)
                .await?
                .subscribe("big")
                .await?;
            Ok(())
        });
    }

    // req: WIRE-001, STS-5, ARC-6
    #[test]
    fn a_stream_that_waits_for_room_ends_when_it_is_too_old() {
        // rulings: M10-Q20, Q22
        at_a_server(async |server| {
            for i in 0..100 {
                register("web", &format!("a{i}"), 0, 40 << 10).await?;
            }
            let mut deaf = Vec::new();
            for i in 0..12 {
                let mut client = Client::connect(&server, 1 << 20).await?;
                let mut streams = Vec::new();
                // More than have room with 16 KiB each.
                for _ in 0..80 {
                    streams.push(client.subscribe("web").await?);
                }
                client.stop_reading();
                deaf.push((client, streams));
                tokio::time::sleep(Duration::from_millis(100)).await;
                // Another version, all of it.
                let node = json!({"Node": "web", "Address": format!("192.0.2.{}", i + 2)});
                let node: RegisterRequest = serde_json::from_value(node)?;
                rpc(&addr(1), "Catalog.Register", &enc(&node)).await?;
            }
            let open = || server.subscriptions();
            within(Duration::from_secs(1), "the end of the oldest", || {
                open().old_bytes <= 64 << 20
            })
            .await?;
            assert!(open().old_bytes > 32 << 20, "{:?}", open());
            Ok(())
        });
    }

    // req: WIRE-001, STS-5, ARC-6
    #[test]
    fn a_stream_without_a_window_holds_up_no_other() {
        // ruling: M10-Q22: all on one connection.
        at_a_server(async |server| {
            register("web", "a", 1, 1 << 20).await?;
            register("db", "a", 1, 0).await?;
            // The windows of all these take more than the connection has room for.
            let mut client = Client::connect(&server, 16 << 10).await?;
            let mut stuck = Vec::new();
            for _ in 0..200 {
                stuck.push(client.subscribe("web").await?);
            }
            let (mut db, _send) = client.subscribe("db").await?;
            for port in 2..50 {
                let chunk = timeout(Duration::from_secs(1), db.body_mut().data()).await?;
                assert!(!chunk.unwrap()?.is_empty());
                register("db", "a", port, 0).await?;
            }
            Ok(())
        });
    }

    // req: WIRE-007
    #[test]
    fn transfer_ids_parse_as_section_5_1() {
        // rpc.md §5.1: tag 0a, then the length and the ID; empty without one.
        assert_eq!(transfer_id(&[]), Some(String::new()));
        let mut m = vec![0x0a, 36];
        m.extend_from_slice(&[b'a'; 36]);
        assert_eq!(transfer_id(&m), Some("a".repeat(36)));
        // A two-byte length.
        let mut long = vec![0x0a, 0xac, 1];
        long.extend_from_slice(&[b'b'; 172]);
        assert_eq!(transfer_id(&long), Some("b".repeat(172)));
        for bad in [
            &[0x0a, 3, b'a'][..],
            &[0x12, 0],
            &[0x0a],
            &[0x0a, 0x80, 0x80, 0x80, 0x80],
        ] {
            assert_eq!(transfer_id(bad), None, "{bad:?}");
        }
        assert_eq!(transfer_id(&[0x0a, 1, 0xff]), None);
        // rpc.md §8.2: the flag and the length.
        assert_eq!(payload(&[0, 0, 0, 0, 1, 7]), Some(&[7][..]));
        for bad in [&[1, 0, 0, 0, 0][..], &[0, 0, 0, 0, 2, 7], &[0, 0, 0]] {
            assert_eq!(payload(bad), None, "{bad:?}");
        }
    }

    // req: WIRE-007
    #[test]
    fn a_relayed_message_reads_back() {
        for len in [0, 1, 36, 127, 128, 300, 20_000] {
            let id = "a".repeat(len);
            let message = transfer_message(&id);
            assert_eq!(payload(&message).and_then(transfer_id), Some(id), "{len}");
        }
        // rpc.md §9.14: an empty request.
        assert_eq!(transfer_message(""), [0; 5]);
    }

    // req: WIRE-007
    #[test]
    fn grpc_message_is_a_header_value() {
        let h = grpc_status(UNKNOWN, "id \u{e9}\n");
        assert_eq!(h["grpc-status"], "2");
        assert_eq!(h["grpc-message"], "id %C3%A9%0A");
        // ruling: M10-Q25: the length is that of what is sent, and no character is cut.
        for (text, length) in [
            ("x", TEXT),
            ("\u{1f980}", TEXT / 12 * 12),
            ("%", TEXT / 3 * 3),
        ] {
            let h = grpc_status(UNKNOWN, &text.repeat(9000));
            assert_eq!(h["grpc-message"].len(), length);
        }
    }
}
