//! The timers of a connection's socket (http-api.md §9.7; ruling M5-Q12). They are absolute: a
//! client that sends or reads a little now and then does not extend them.
//!
//! [`Timed`] is the stream hyper works on. It shares its [`State`] with the [`Exchange`], by
//! which the service tells where a request begins and its answer ends. hyper polls the stream on
//! each of its turns, so a deadline is an error of a pending read or write, and hyper then
//! closes without an answer.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::http::Uri;
use axum::http::uri::PathAndQuery;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep, sleep_until};

/// For a request's header, from its first byte; for the first one from the accept (http-api.md
/// §9.7).
const HEADER: Duration = Duration::from_secs(10);
/// Between an answer and the next request (http-api.md §9.7).
const IDLE: Duration = Duration::from_secs(120);
/// For an answer, from the end of its request's header (http-api.md §9.7).
const ANSWER: Duration = Duration::from_mins(15);
/// For what goes out without a request: hyper's own refusals and the end of TLS (unsu value).
const CLOSE: Duration = Duration::from_secs(10);
/// The most of a request line that is kept: the longest method of a route and the longest target
/// hyper takes.
const LINE_MAX: usize = "OPTIONS ".len() + 65_534;

#[derive(Clone, Copy)]
enum Phase {
    /// Until then the header must be here.
    Header(Instant),
    /// The service has a request, or hyper still writes its answer's body.
    Busy,
    /// The answer is done; until then the next request must begin.
    Idle(Instant),
}

struct State {
    phase: Phase,
    /// While it is set, something is to be written, and no deadline for reads counts.
    write_by: Option<Instant>,
    /// Whether the next request began while the answer still went out.
    early: bool,
    /// The request line up to its first `#`.
    line: Vec<u8>,
    /// What ended `line`: a `#` or a line feed.
    line_end: Option<u8>,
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
    fn received(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        match self.phase {
            // Of its body, or of a request behind it.
            Phase::Busy => return,
            Phase::Idle(_) if self.write_by.is_some() => self.early = true,
            Phase::Idle(_) => self.phase = Phase::Header(Instant::now() + HEADER),
            Phase::Header(_) => {}
        }
        for &byte in bytes {
            if self.line_end.is_some() || self.line.len() >= LINE_MAX {
                return;
            }
            match byte {
                // Empty lines before a request count for nothing.
                b'\r' | b'\n' if self.line.is_empty() => {}
                b'#' | b'\n' => self.line_end = Some(byte),
                _ => self.line.push(byte),
            }
        }
    }

    /// Whether the target of the request that begins, `uri`, went on with a `#`, where `http::Uri`
    /// ends.
    fn is_cut(&mut self, uri: &Uri) -> bool {
        let line = std::mem::take(&mut self.line);
        let target = uri.path_and_query().map_or("", PathAndQuery::as_str);
        // The comparison keeps out a `#` of something else: of a body that nobody read, or of a
        // header whose request began behind another one.
        self.line_end.take() == Some(b'#') && line.ends_with(target.as_bytes())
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

/// Where the service tells of the requests of a connection.
#[derive(Clone)]
pub(super) struct Exchange(Arc<Mutex<State>>);

impl Exchange {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The service gets a request for `uri`; whether a raw `#` cut that short.
    pub(super) fn begin(&self, uri: &Uri) -> bool {
        let mut state = self.state();
        state.phase = Phase::Busy;
        state.write_by = Some(Instant::now() + ANSWER);
        state.is_cut(uri)
    }

    /// hyper has the last of the answer. The idle time runs from its last write, see
    /// [`State::flushed`].
    pub(super) fn end(&self) {
        self.state().phase = Phase::Idle(Instant::now() + IDLE);
    }
}

/// A stream with the timers.
pub(super) struct Timed<S> {
    io: S,
    exchange: Exchange,
    /// For [`State::deadline`].
    timer: Pin<Box<Sleep>>,
}

impl<S> Timed<S> {
    /// `io`, whose first header is awaited from now on.
    pub(super) fn new(io: S) -> (Self, Exchange) {
        let by = Instant::now() + HEADER;
        let exchange = Exchange(Arc::new(Mutex::new(State {
            phase: Phase::Header(by),
            write_by: None,
            early: false,
            line: Vec::new(),
            line_end: None,
        })));
        let timed = Self {
            io,
            exchange: exchange.clone(),
            timer: Box::pin(sleep_until(by)),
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
        match self.timer.as_mut().poll(cx) {
            Poll::Ready(()) => Err(io::ErrorKind::TimedOut.into()),
            Poll::Pending => Ok(()),
        }
    }

    /// Holds a write, a flush or a shutdown that is pending to the deadline.
    fn wrote<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if polled.is_pending() {
            let by = Instant::now() + CLOSE;
            self.exchange.state().write_by.get_or_insert(by);
            self.check(cx)?;
        }
        polled
    }

    fn is_writing(&self) -> bool {
        self.exchange.state().write_by.is_some()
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
            // Else the write fails.
            if !this.is_writing() {
                checked?;
            }
        } else {
            let read = buf.filled().get(before..).unwrap_or_default();
            this.exchange.state().received(read);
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
        let this = self.get_mut();
        let polled = Pin::new(&mut this.io).poll_write(cx, buf);
        this.wrote(cx, polled)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.io).poll_write_vectored(cx, bufs);
        this.wrote(cx, polled)
    }

    /// Without it hyper would copy every body into a buffer of its own.
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.io).poll_flush(cx);
        if let Poll::Ready(Ok(())) = polled {
            this.exchange.state().flushed();
            // hyper does not read again after this, so nothing else would wake an idle connection.
            let checked = this.check(cx);
            if !this.is_writing() {
                checked?;
            }
        }
        this.wrote(cx, polled)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.io).poll_shutdown(cx);
        this.wrote(cx, polled)
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::serve::tests::{Conn, assert_at, connect, connect_tls, get, read_answer};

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
    }

    // req: API-003, KV-001
    #[tokio::test(start_paused = true)]
    async fn a_number_sign_counts_only_right_behind_the_target() {
        let cut = |before: &[u8], early: &[u8], late: &[u8]| {
            let (_, exchange) = Timed::new(());
            let uri = Uri::from_static("/v1/kv/a");
            assert!(!exchange.begin(&uri));
            exchange.state().received(before);
            exchange.end();
            exchange.state().received(early);
            exchange.state().flushed();
            exchange.state().received(late);
            exchange.begin(&uri)
        };
        let rest = &b"/v1/kv/a#b HTTP/1.1\r\n"[..];
        assert!(cut(b"", b"", &[&b"GET "[..], rest].concat()));
        // A header of a request behind another one, and a body that nobody read.
        assert!(!cut(b"GET /v1/kv/a HTTP/1.1\r\nX: ", b"", b"a#b\r\n"));
        assert!(!cut(b"", b"GET /v1/kv/a HTTP/1.1\r\nX: ", b"a#b\r\n"));
        assert!(!cut(b"", b"", b"a#bGET /v1/kv/a HTTP/1.1\r\n"));
        assert!(cut(b"", b"", &[&b"abGET "[..], rest].concat()));
        // Any longer target is refused by hyper.
        let long = "a".repeat(LINE_MAX);
        assert!(!cut(b"", b"", &[long.as_bytes(), rest].concat()));
    }
}
