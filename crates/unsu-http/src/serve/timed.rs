//! The timers of a connection's socket (http-api.md §9.7; ruling M5-Q12). They are absolute: a
//! client that sends or reads a little now and then does not extend them.
//!
//! [`Timed`] is the stream hyper works on. It shares its [`State`] with the [`Exchange`], by
//! which the service tells where a request begins and its answer ends. hyper polls the stream on
//! each of its turns, so a deadline is an error of a pending read or write, and hyper then
//! closes without an answer.
//!
//! [`Part`] follows the client's messages from one to the next as hyper does. By that a byte is
//! known as the first of a header, and a `#` as one of a request line.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, ReadBuf, copy, sink};
use tokio::time::{Instant, Sleep, sleep_until};

/// For a request's header, from its first byte; for the first one from the accept (http-api.md
/// §9.7).
const HEADER: Duration = Duration::from_secs(10);
/// Between an answer and the next request (http-api.md §9.7).
const IDLE: Duration = Duration::from_secs(120);
/// For a request's body and its answer together, from the end of the header (http-api.md §9.7).
const ANSWER: Duration = Duration::from_mins(15);
/// For what goes out without a request: hyper's own refusals and the end of TLS (unsu value).
const CLOSE: Duration = Duration::from_secs(10);
/// For the reader of an answer without an end, from the first byte that waits for him until he takes one
/// (ruling M13-Q7).
const STALLED: Duration = Duration::from_secs(60);
/// The empty lines that may precede a request (unsu value): hyper reads all of them again with
/// each byte that comes behind them.
const BLANKS: u8 = 64;

#[derive(Clone, Copy)]
enum Phase {
    /// Until then the header must be here.
    Header(Instant),
    /// The service has a request, or hyper still writes its answer's body.
    Busy,
    /// The answer is done; until then the next request must begin.
    Idle(Instant),
}

/// Where in the client's messages the last byte is that was read.
enum Part {
    /// In front of a request, behind that many empty lines.
    Blank(u8),
    /// In a request line.
    Line,
    /// In the header behind it, at the begin of a line or not.
    Header { is_empty: bool },
    /// Behind a whole header, with these bytes. hyper has them too, and gives the request to the
    /// service, which tells the length of the body.
    Held(Vec<u8>),
    /// In a body, that far from its end; `u64::MAX` and less for one of unknown length.
    Body(u64),
}

/// What goes without the deadline of an answer, see [`NoDeadline`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum Free {
    Nothing,
    /// The work on a request.
    Work,
    /// An answer without an end.
    Stream,
}

struct State {
    phase: Phase,
    /// While it is set, something is to be written, and no deadline for reads counts.
    write_by: Option<Instant>,
    /// Whether the next request began before the answer was out.
    early: bool,
    part: Part,
    /// Whether the last request line has a `#`.
    is_cut: bool,
    free: Free,
}

impl State {
    /// The deadline that counts now.
    fn deadline(&self) -> Option<Instant> {
        self.write_by.or(match self.phase {
            Phase::Header(by) | Phase::Idle(by) => Some(by),
            Phase::Busy => None,
        })
    }

    /// The client sent `bytes`.
    fn received(&mut self, mut bytes: &[u8]) {
        if let Part::Body(left) = &mut self.part {
            let body = bytes
                .len()
                .min(usize::try_from(*left).unwrap_or(usize::MAX));
            *left -= body as u64;
            bytes = bytes.get(body..).unwrap_or_default();
        }
        if bytes.is_empty() {
            return;
        }
        match self.phase {
            Phase::Idle(_) if self.write_by.is_none() => {
                self.phase = Phase::Header(Instant::now() + HEADER);
            }
            Phase::Busy | Phase::Idle(_) => self.early = true,
            Phase::Header(_) => {}
        }
        for (at, &byte) in bytes.iter().enumerate() {
            match (&mut self.part, byte) {
                (Part::Held(rest), _) => {
                    rest.extend_from_slice(bytes.get(at..).unwrap_or_default());
                    return;
                }
                (Part::Body(_), b'\n') => self.part = Part::Blank(1),
                (Part::Blank(n), b'\n') => *n = n.saturating_add(1),
                (Part::Line, b'\n') => self.part = Part::Header { is_empty: true },
                (Part::Header { is_empty: true }, b'\n') => self.part = Part::Held(Vec::new()),
                (_, b'\r') => {}
                (Part::Body(_) | Part::Blank(_), _) => {
                    self.part = Part::Line;
                    self.is_cut = byte == b'#';
                }
                (Part::Line, _) => self.is_cut |= byte == b'#',
                (Part::Header { is_empty }, _) => *is_empty = byte == b'\n',
            }
        }
    }

    /// Everything hyper had is written.
    fn flushed(&mut self) {
        // hyper also flushes nothing while the service still works.
        if matches!(self.phase, Phase::Busy) || self.write_by.take().is_none() {
            return;
        }
        if matches!(self.phase, Phase::Idle(_)) {
            let now = Instant::now();
            self.phase = if std::mem::take(&mut self.early) {
                Phase::Header(now + HEADER)
            } else {
                Phase::Idle(now + IDLE)
            };
        }
    }
}

/// Lets the handler of this request take the 900 s off it (ruling M5-Q79). In the extensions of
/// every request.
#[derive(Clone)]
pub(crate) struct NoDeadline(pub(super) Exchange);

impl NoDeadline {
    /// The handler may take as long as it does, and must itself end a body that stalls. The answer
    /// has [`ANSWER`] again.
    pub(crate) fn lift(&self) {
        let mut state = self.0.state();
        state.free = Free::Work;
        state.write_by = None;
    }

    /// The answer may go on for ever, as long as its reader takes what there is within [`STALLED`].
    pub(crate) fn stream(&self) {
        let mut state = self.0.state();
        state.free = Free::Stream;
        state.write_by = None;
    }
}

/// Where the service tells of the requests of a connection.
#[derive(Clone)]
pub(super) struct Exchange(Arc<Mutex<State>>);

impl Exchange {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The service gets a request with a body of `length`, `None` when hyper does not know it;
    /// whether the request line has a `#`, where `http::Uri` ends.
    pub(super) fn begin(&self, length: Option<u64>) -> bool {
        let mut state = self.state();
        state.phase = Phase::Busy;
        state.write_by = Some(Instant::now() + ANSWER);
        state.free = Free::Nothing;
        state.early = false;
        // Nothing is read as a request behind a body of unknown length.
        let body = Part::Body(length.unwrap_or(u64::MAX));
        let Part::Held(rest) = std::mem::replace(&mut state.part, body) else {
            // hyper sees another request than this does, which must not happen.
            return true;
        };
        let is_cut = state.is_cut;
        state.received(&rest);
        is_cut
    }

    /// The service has made its answer, for which a lifted request has its time from now on.
    pub(super) fn answered(&self) {
        let mut state = self.state();
        if state.free == Free::Work {
            state.free = Free::Nothing;
            state.write_by = Some(Instant::now() + ANSWER);
        }
    }

    /// Whether the client owes bytes of the body.
    // shortcut: the end of a chunked body is not seen, so it is always owed, and a request with one
    // is cut after `ANSWER` though the work goes on; the one route that works that long,
    // `PUT /v1/snapshot`, lifts it ([`NoDeadline`]). Upgrade: a wrapper around the body that tells
    // its end.
    pub(super) fn owes_body(&self) -> bool {
        matches!(self.state().part, Part::Body(left) if left > 0)
    }

    /// hyper has the last of the answer. The idle time runs from its last write, see
    /// [`State::flushed`].
    pub(super) fn end(&self) {
        let (mut state, now) = (self.state(), Instant::now());
        if state.free == Free::Stream {
            state.free = Free::Nothing;
            state.write_by = Some(now + ANSWER);
        }
        state.phase = Phase::Idle(now + IDLE);
    }
}

/// A stream with the timers.
pub(super) struct Timed<S> {
    io: S,
    exchange: Exchange,
    /// For [`State::deadline`].
    timer: Pin<Box<Sleep>>,
    /// Whether a read has told that the time is over. hyper takes that for the client's end and
    /// closes in order, for which writes must go on.
    read_is_over: bool,
    /// Whether the time was over before the body was here. hyper then still writes the answer of
    /// the service, of which nothing may go out (ruling M5-Q47).
    body_is_over: bool,
}

impl<S> Timed<S> {
    /// `io`, whose first header is awaited from now on.
    pub(super) fn new(io: S) -> (Self, Exchange) {
        let by = Instant::now() + HEADER;
        let exchange = Exchange(Arc::new(Mutex::new(State {
            phase: Phase::Header(by),
            write_by: None,
            early: false,
            part: Part::Blank(0),
            is_cut: false,
            free: Free::Nothing,
        })));
        let timed = Self {
            io,
            exchange: exchange.clone(),
            timer: Box::pin(sleep_until(by)),
            read_is_over: false,
            body_is_over: false,
        };
        (timed, exchange)
    }

    /// Sets the timer to the deadline that counts now.
    ///
    /// # Errors
    /// `TimedOut` when it has passed.
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        let Some(by) = self.exchange.state().deadline() else {
            return Ok(());
        };
        if self.timer.deadline() != by {
            self.timer.as_mut().reset(by);
        }
        // The timer alone does not tell it to a connection that is always busy: tokio then holds
        // back both.
        if self.timer.as_mut().poll(cx).is_ready() || Instant::now() >= by {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }

    /// Polls a write, a flush or a shutdown, and holds one that is pending to the deadline.
    fn timed_write<T>(
        &mut self,
        cx: &mut Context<'_>,
        poll: impl FnOnce(Pin<&mut S>, &mut Context<'_>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>>
    where
        S: Unpin,
    {
        if self.body_is_over {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        let polled = poll(Pin::new(&mut self.io), cx);
        if polled.is_pending() {
            let mut state = self.exchange.state();
            // Of a lifted request that is a `100 Continue`: without it no body comes, and the
            // handler ends that.
            if state.free != Free::Work {
                let is_stream = state.free == Free::Stream;
                let most = if is_stream { STALLED } else { CLOSE };
                state.write_by.get_or_insert(Instant::now() + most);
            }
            drop(state);
            self.check(cx)?;
        } else {
            let mut state = self.exchange.state();
            if state.free == Free::Stream {
                state.write_by = None;
            }
        }
        polled
    }

    fn is_writing(&self) -> bool {
        self.exchange.state().write_by.is_some()
    }

    /// Reads on without the timers and throws it away, until the client ends or `max` bytes came.
    pub(super) async fn discard(&mut self, max: u64)
    where
        S: AsyncRead + Unpin,
    {
        // An error is the client's end as well. On a forged TLS record rustls panics here in a debug
        // build, as it wants to send an alert behind its last one; only this connection ends.
        let _ = copy(&mut (&mut self.io).take(max), &mut sink()).await;
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Timed<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let polled = Pin::new(&mut this.io).poll_read(cx, buf);
        if polled.is_pending() {
            let checked = this.check(cx);
            if checked.is_err() && this.exchange.owes_body() {
                this.body_is_over = true;
                return Poll::Ready(checked);
            }
            // Else the write fails.
            if !this.is_writing() {
                this.read_is_over = checked.is_err();
                checked?;
            }
        } else {
            let read = buf.filled().get(before..).unwrap_or_default();
            let mut state = this.exchange.state();
            state.received(read);
            if matches!(state.part, Part::Blank(n) if n > BLANKS) {
                return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
            }
        }
        polled
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Timed<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut()
            .timed_write(cx, |io, cx| io.poll_write(cx, buf))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let write = |io: Pin<&mut S>, cx: &mut Context<'_>| io.poll_write_vectored(cx, bufs);
        self.get_mut().timed_write(cx, write)
    }

    /// Without it hyper would copy every body into a buffer of its own.
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let polled = this.timed_write(cx, AsyncWrite::poll_flush);
        if let Poll::Ready(Ok(())) = polled {
            this.exchange.state().flushed();
            // hyper does not read again after this, so nothing else would wake an idle connection.
            let checked = this.check(cx);
            if !this.is_writing() && !this.read_is_over {
                checked?;
            }
        }
        polled
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().timed_write(cx, AsyncWrite::poll_shutdown)
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::Request;
    use tokio::io::{AsyncWriteExt as _, DuplexStream};
    use tokio::time::{sleep, timeout};
    use tower::ServiceExt as _;

    use super::*;
    use crate::serve::tests::{
        Conn, assert_at, connect, connect_tls, get, put, put_body, read_answer,
    };
    use crate::support::{Cluster, Opts, config, sim};
    use crate::{Api, ConnInfo, router};

    const S: Duration = Duration::from_secs(1);

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn stalled_reader_that_sends_a_byte_is_cut_after_15_min() {
        let start = Instant::now();
        let (mut client, conn) = connect();
        client.write_all(&get("/big")).await.unwrap();
        sleep(S).await;
        client.write_all(b"G").await.unwrap();
        // http-api.md §9.7.
        assert_at(start, conn.ended().await, 900);
    }

    /// Sends `sent` and then `step` every 10 s: the connection ends after 900 s, and the client
    /// has read nothing.
    async fn is_cut<C: AsyncRead + AsyncWrite + Unpin>(
        (mut client, conn): (C, Conn),
        sent: &[u8],
        step: &[u8],
    ) {
        let start = Instant::now();
        client.write_all(sent).await.unwrap();
        client.flush().await.unwrap();
        let steps = async {
            loop {
                sleep(10 * S).await;
                let _ = client.write_all(step).await;
                let _ = client.flush().await;
            }
        };
        let end = tokio::select! { end = conn.ended() => end, () = steps => return };
        // http-api.md §9.7; ruling: M5-Q12, Q47.
        assert_at(start, end, 900);
        let mut read = Vec::new();
        // Over TLS this is an error, as the server ends without a word.
        let _ = client.read_to_end(&mut read).await;
        assert_eq!(String::from_utf8_lossy(&read), "");
    }

    // req: ARC-6, API-001, WIRE-006
    #[tokio::test(start_paused = true)]
    async fn a_stalled_body_is_cut_after_15_min() {
        for (line, sent) in [
            ("Content-Length: 10", "hello"),
            ("Transfer-Encoding: chunked", "a\r\nhello"),
        ] {
            let request = [&put_body(line), sent.as_bytes()].concat();
            is_cut(connect(), &request, b"").await;
            is_cut(connect_tls().await, &request, b"").await;
        }
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn a_trickled_body_is_cut_after_15_min() {
        is_cut(connect(), &put_body("Content-Length: 1000"), b"x").await;
        let chunked = put_body("Transfer-Encoding: chunked");
        is_cut(connect_tls().await, &chunked, b"1\r\nx\r\n").await;
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn a_whole_body_is_answered_late_too() {
        let (mut client, _conn) = connect();
        for _ in 0..2 {
            let request = [&put_body("Content-Length: 6")[..], b"hello"].concat();
            client.write_all(&request).await.unwrap();
            sleep(890 * S).await;
            client.write_all(b"!").await.unwrap();
            let (head, body) = read_answer(&mut client).await;
            assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
            assert_eq!(body, b"hello!");
        }
    }

    // req: ARC-6
    #[tokio::test(start_paused = true)]
    async fn a_body_that_never_pauses_ends_too() {
        // As an endless `0000...` for the size of a chunk does.
        let (_client, server) = tokio::io::duplex(1024);
        let (mut timed, exchange) = Timed::new(server);
        exchange.begin(None);
        sleep(900 * S).await;
        let read = std::future::poll_fn(|cx| {
            // tokio ends the turn of a task that is always busy, for its timers as well.
            while let Poll::Ready(turn) = tokio::task::coop::poll_proceed(cx) {
                turn.made_progress();
            }
            Poll::Ready(Pin::new(&mut timed).poll_read(cx, &mut ReadBuf::new(&mut [0])))
        });
        assert!(matches!(read.await, Poll::Ready(Err(_))));
    }

    // req: ARC-6
    #[tokio::test(start_paused = true)]
    async fn nothing_is_written_behind_a_cut_body() {
        // ruling: M5-Q47
        let (mut client, server) = tokio::io::duplex(1024);
        let (mut timed, exchange) = Timed::new(server);
        exchange.begin(Some(1));
        let start = Instant::now();
        let read = timeout(1_000 * S, timed.read(&mut [0])).await;
        let mut kinds = vec![read.expect("still open").unwrap_err().kind()];
        assert_at(start, Instant::now(), 900);
        kinds.push(timed.write(b"x").await.unwrap_err().kind());
        let parts = [IoSlice::new(b"x")];
        kinds.push(timed.write_vectored(&parts).await.unwrap_err().kind());
        kinds.push(timed.flush().await.unwrap_err().kind());
        kinds.push(timed.shutdown().await.unwrap_err().kind());
        assert_eq!(kinds, [io::ErrorKind::TimedOut; 5]);
        drop(timed);
        assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    }

    /// Waits until the server closes, which sends nothing before.
    async fn closed(client: &mut DuplexStream) -> Instant {
        let read = timeout(1_000 * S, client.read(&mut [0])).await;
        assert_eq!(read.expect("still open").unwrap(), 0);
        Instant::now()
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn silent_client_is_closed_after_10_s() {
        let start = Instant::now();
        let (mut client, _conn) = connect();
        assert_at(start, closed(&mut client).await, 10);
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn partial_header_is_closed_after_10_s() {
        let start = Instant::now();
        let (mut client, _conn) = connect();
        client.write_all(b"GET / HTTP/1.1\r\nHost:").await.unwrap();
        assert_at(start, closed(&mut client).await, 10);

        // One that grows.
        let start = Instant::now();
        let (mut client, _conn) = connect();
        client.write_all(b"GET / HTTP/1.1\r\nHost:").await.unwrap();
        let mut end = None;
        while end.is_none() && start.elapsed() < 100 * S {
            if timeout(2 * S, closed(&mut client)).await.is_ok() {
                end = Some(Instant::now());
            } else {
                let _ = client.write_all(b"x").await;
            }
        }
        assert_at(start, end.expect("still open"), 10);
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn idle_connection_is_closed_after_120_s() {
        let (mut client, _conn) = connect();
        for _ in 0..2 {
            client.write_all(&get("/")).await.unwrap();
            assert_eq!(read_answer(&mut client).await.1, b"ok0");
            sleep(119 * S).await;
        }
        client.write_all(&get("/")).await.unwrap();
        assert_eq!(read_answer(&mut client).await.1, b"ok0");
        assert_at(Instant::now(), closed(&mut client).await, 120);
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn idle_starts_after_an_empty_body_too() {
        let (mut client, _conn) = connect();
        client.write_all(&get("/none")).await.unwrap();
        assert!(read_answer(&mut client).await.0.starts_with("HTTP/1.1 404"));
        assert_at(Instant::now(), closed(&mut client).await, 120);
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn slow_second_header_gets_10_s() {
        let (mut client, _conn) = connect();
        client.write_all(&get("/")).await.unwrap();
        read_answer(&mut client).await;
        sleep(60 * S).await;
        let start = Instant::now();
        client.write_all(b"GET / HT").await.unwrap();
        assert_at(start, closed(&mut client).await, 10);
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn the_rest_of_a_body_is_no_header() {
        let (mut client, _conn) = connect();
        client.write_all(&put("/body?1", "\r\n")).await.unwrap();
        read_answer(&mut client).await;
        // http-api.md §9.7.
        assert_at(Instant::now(), closed(&mut client).await, 120);
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn a_header_begun_during_the_work_gets_10_s_after_it() {
        for request in [get("/?5"), put("/none?5", "")] {
            let (mut client, _conn) = connect();
            client.write_all(&request).await.unwrap();
            client.write_all(b"GET / HT").await.unwrap();
            read_answer(&mut client).await;
            assert_at(Instant::now(), closed(&mut client).await, 10);
        }
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn only_64_line_ends_may_precede_a_request() {
        let (mut client, _conn) = connect();
        for _ in 0..3 {
            for _ in 0..64 {
                client.write_all(b"\r\n").await.unwrap();
            }
            sleep(S).await;
            client.write_all(&get("/")).await.unwrap();
            assert_eq!(read_answer(&mut client).await.1, b"ok0");
        }
        let start = Instant::now();
        client.write_all(&b"\r\n".repeat(65)).await.unwrap();
        assert_at(start, closed(&mut client).await, 0);
    }

    /// Reads up to 1 KiB every `step` until the end of the connection, or of the answer of
    /// `/big`; how much came.
    async fn read_slowly(client: &mut DuplexStream, step: Duration) -> usize {
        let mut body = 0;
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(client.read_u8().await.unwrap());
        }
        while body < 1 << 20 {
            sleep(step).await;
            match client.read(&mut [0; 1024]).await.unwrap() {
                0 => break,
                n => body += n,
            }
        }
        body
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn slow_reader_is_not_idle() {
        for early in ["", "GET / HTTP/1.1\r\nHo"] {
            let (mut client, _conn) = connect();
            client.write_all(&get("/big")).await.unwrap();
            client.write_all(early.as_bytes()).await.unwrap();
            assert_eq!(read_slowly(&mut client, S / 2).await, 1 << 20);
            // The next request is answered, too: late, or the half that is missing.
            if early.is_empty() {
                sleep(119 * S).await;
            }
            let request = &get("/")[early.len()..];
            client.write_all(request).await.unwrap();
            assert_eq!(read_answer(&mut client).await.1, b"ok0");
        }
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn a_header_begun_during_the_answer_gets_10_s_after_it() {
        let (mut client, _conn) = connect();
        client.write_all(&get("/big")).await.unwrap();
        sleep(S).await;
        client.write_all(b"GET /").await.unwrap();
        assert_eq!(read_slowly(&mut client, Duration::ZERO).await, 1 << 20);
        assert_at(Instant::now(), closed(&mut client).await, 10);
    }

    /// A stream that takes and gives nothing.
    struct Stuck;

    impl AsyncRead for Stuck {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for Stuck {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    // req: ARC-6
    #[tokio::test]
    async fn bodies_are_written_without_a_copy() {
        let (mut client, server) = tokio::io::duplex(1024);
        let mut timed = Timed::new(server).0;
        assert!(timed.is_write_vectored());
        let parts = [IoSlice::new(b"ab"), IoSlice::new(b"cd")];
        assert_eq!(timed.write_vectored(&parts).await.unwrap(), 4);
        let mut read = [0; 4];
        client.read_exact(&mut read).await.unwrap();
        assert_eq!(&read, b"abcd");
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn what_goes_out_without_a_request_gets_10_s() {
        async fn cut<T>(after: Duration, write: impl Future<Output = io::Result<T>>) {
            sleep(after).await;
            let start = Instant::now();
            let ended = timeout(1_000 * S, write).await.expect("still open");
            assert_eq!(ended.err().unwrap().kind(), io::ErrorKind::TimedOut);
            assert_at(start, Instant::now(), 10);
        }
        // Not the end of the first header's time.
        cut(5 * S, Timed::new(Stuck).0.shutdown()).await;
        cut(5 * S, Timed::new(Stuck).0.write(b"x")).await;
        cut(5 * S, Timed::new(Stuck).0.flush()).await;
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn stalled_reader_is_cut_after_15_min() {
        let start = Instant::now();
        let (mut client, conn) = connect();
        // The wait of the handler counts.
        client.write_all(&get("/big?100")).await.unwrap();
        assert_at(start, conn.ended().await, 900);
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn slow_reader_is_cut_after_15_min() {
        let start = Instant::now();
        let (mut client, conn) = connect();
        client.write_all(&get("/big")).await.unwrap();
        // http-api.md §9.7: absolute.
        let read = read_slowly(&mut client, 2 * S).await;
        assert!((400 << 10..500 << 10).contains(&read), "{read}");
        assert_at(start, conn.ended().await, 900);
    }

    // req: ARC-6, API-001, WIRE-006
    #[tokio::test(start_paused = true)]
    async fn stalled_close_over_tls_is_cut() {
        let start = Instant::now();
        let (mut client, conn): (_, Conn) = connect_tls().await;
        let request = b"GET /big HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        client.write_all(request).await.unwrap();
        client.flush().await.unwrap();
        assert_at(start, conn.ended().await, 900);
    }

    // req: API-007, ARC-6 (ruling M13-Q7)
    #[tokio::test(start_paused = true)]
    async fn an_idle_monitor_stays() {
        let (mut client, conn) = connect();
        client.write_all(&get("/stream?3600")).await.unwrap();
        let mut sent = Vec::new();
        let start = Instant::now();
        for hours in 0..3_u32 {
            let want = (4 << 10) * (hours as usize + 1);
            while sent.len() < want {
                // Slower than an answer that ends may be read.
                sleep(50 * S).await;
                assert_ne!(client.read_buf(&mut sent).await.unwrap(), 0);
            }
            let took = Instant::now() - start;
            assert!(took >= 3600 * S * hours, "{took:?}");
        }
        drop(client);
        // Seen at once, not with the next piece.
        let end = Instant::now();
        assert_at(end, conn.ended().await, 0);
    }

    // req: API-007, ARC-6 (ruling M13-Q7)
    #[tokio::test(start_paused = true)]
    async fn a_monitor_that_nobody_reads_is_cut_after_60_s() {
        let start = Instant::now();
        let (mut client, conn) = connect();
        client.write_all(&get("/stream?1")).await.unwrap();
        // He reads for a while, then no more.
        while Instant::now() < start + 1_000 * S {
            sleep(S / 10).await;
            assert_ne!(client.read(&mut [0; 1024]).await.unwrap(), 0);
        }
        let end = conn.ended().await - start;
        assert!((1_059 * S..1_062 * S).contains(&end), "{end:?}");
    }

    // req: API-006
    #[tokio::test(start_paused = true)]
    async fn a_long_wait_outlives_the_idle_timer() {
        let (mut client, _conn) = connect();
        // http-api.md §9.12: the time for the answer does not end a wait either.
        for secs in [600, 1_000] {
            let start = Instant::now();
            client.write_all(&get(&format!("/?{secs}"))).await.unwrap();
            let answer = read_answer(&mut client).await.1;
            assert_eq!(answer, format!("ok{secs}").as_bytes());
            assert_at(start, Instant::now(), secs);
        }
    }

    // req: API-001
    #[tokio::test(start_paused = true)]
    async fn pipelined_requests_are_answered_in_order() {
        let (mut client, _conn) = connect();
        let all = [get("/?2"), get("/?1"), get("/none"), get("/?3")].concat();
        client.write_all(&all).await.unwrap();
        for want in ["ok2", "ok1", "", "ok3"] {
            assert_eq!(read_answer(&mut client).await.1, want.as_bytes());
        }

        // The last is no early one, also when it came before the answer in front was out.
        client
            .write_all(&[get("/big"), get("/")].concat())
            .await
            .unwrap();
        assert_eq!(read_answer(&mut client).await.1.len(), 1 << 20);
        assert_eq!(read_answer(&mut client).await.1, b"ok0");
        assert_at(Instant::now(), closed(&mut client).await, 120);
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn an_early_request_is_early_once() {
        let (_, exchange) = Timed::new(());
        exchange.state().received(&[get("/"), get("/")].concat());
        // hyper can take the second before the first answer is out.
        for _ in 0..2 {
            assert!(!exchange.begin(Some(0)));
            exchange.end();
        }
        exchange.state().flushed();
        assert!(matches!(exchange.state().phase, Phase::Idle(_)));
    }

    // req: ARC-6, API-001, SNAP-001
    #[test]
    fn only_a_restore_is_lifted() {
        // ruling: M5-Q79
        let mut sim = sim(60);
        let c = Cluster::start(&mut sim, 1, &Opts::default());
        sim.client("test", async move {
            c.started().await?;
            let app = router(Api::new(
                c.server(1).unwrap(),
                config(&c.dir(1), "", ""),
                unsu_server::Gossip::default(),
            ));
            let conn = ConnInfo::new("127.0.0.1:40000".parse()?, "127.0.0.1:8500".parse()?);
            for (method, path, lifted) in [
                ("PUT", "/v1/snapshot?stale", true),
                ("GET", "/v1/snapshot?dc=nope", false),
                ("PUT", "/v1/kv/", false),
            ] {
                let (_, exchange) = Timed::new(());
                exchange.begin(Some(1));
                let request = Request::builder().method(method).uri(path);
                let request = request.extension(conn).header("host", "localhost");
                let request = request.extension(NoDeadline(exchange.clone()));
                let answer = app.clone().oneshot(request.body(Body::empty())?).await?;
                assert!(!answer.status().is_success());
                let deadline = exchange.state().deadline();
                assert_eq!(deadline.is_none(), lifted, "{method} {path}");
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: ARC-6, API-003
    #[tokio::test(start_paused = true)]
    async fn what_hyper_should_not_do_ends_the_connection() {
        let (client, server) = tokio::io::duplex(1024);
        let (mut timed, exchange) = Timed::new(server);
        // A request that nobody saw.
        assert!(exchange.begin(Some(0)));
        // The next request after one that was never answered.
        NoDeadline(exchange.clone()).lift();
        exchange.begin(Some(0));
        assert!(exchange.state().free == Free::Nothing);
        // What follows one of unknown length is not kept.
        exchange.state().received(b"GET / HTTP/1.1\r\n\r\n");
        assert!(!exchange.begin(None));
        exchange.state().received(b"1\n\n\nx");
        assert!(matches!(exchange.state().part, Part::Body(_)));
        // No read when the time is over.
        exchange.end();
        timed.flush().await.unwrap();
        sleep(121 * S).await;
        let kind = timed.flush().await.unwrap_err().kind();
        assert_eq!(kind, io::ErrorKind::TimedOut);
        drop(client);
    }
}
