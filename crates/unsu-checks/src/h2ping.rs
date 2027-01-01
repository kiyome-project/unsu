//! H2PING checks (`checks.md` §5.4), and what HTTP/2 needs for gRPC too.

use std::future::poll_fn;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use h2::client::{Builder, Connection, SendRequest};
use h2::{Ping, Reason};
use tokio::time::{Instant, timeout_at};

use crate::net::{First, Opened, Seen, open};
use crate::out::short;
use crate::tls::{Connector, tls_error};
use crate::{Net, State, Status, Tls};

/// The most of an answer's headers, and of its body (ruling M11-Q13).
pub(crate) const ANSWER_MAX: u32 = 64 << 10;

/// How long the end of a connection may take that is not needed any more.
const GOODBYE: Duration = Duration::from_millis(100);

/// A connection with HTTP/2.
pub(crate) struct Http2 {
    conn: Pin<Box<Connection<Seen>>>,
    over: Option<Result<(), h2::Error>>,
    /// The first bytes that came.
    first: First,
    peer: SocketAddr,
}

impl Http2 {
    /// The error is what a check says.
    pub(crate) async fn new(opened: Opened) -> Result<(Self, SendRequest<Bytes>), String> {
        let (seen, first) = Seen::new(opened.stream);
        let mut builder = Builder::new();
        builder
            .enable_push(false)
            .initial_window_size(ANSWER_MAX)
            .initial_connection_window_size(ANSWER_MAX)
            .max_frame_size(16 << 10)
            .max_header_list_size(ANSWER_MAX);
        let (send, conn) = builder
            .handshake(seen)
            .await
            .map_err(|e| match e.get_io() {
                Some(io) => tls_error(opened.peer, io),
                None => short(&e.to_string()).to_owned(),
            })?;
        let http2 = Self {
            conn: Box::pin(conn),
            over: None,
            first,
            peer: opened.peer,
        };
        Ok((http2, send))
    }

    /// Whether the server has said hello: its first frame is SETTINGS (RFC 9113 §3.4).
    pub(crate) fn is_ready(&self) -> bool {
        self.first.get().get(3) == Some(&4)
    }

    /// `work` on this connection, at most until that ends: a PING does not hear of it.
    pub(crate) async fn run<T, E: From<h2::Error>>(
        &mut self,
        work: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let mut work = pin!(work);
        let (conn, over) = (&mut self.conn, &mut self.over);
        poll_fn(|cx| {
            if over.is_none()
                && let Poll::Ready(end) = conn.as_mut().poll(cx)
            {
                *over = Some(end);
            }
            match work.as_mut().poll(cx) {
                // `why` knows the end.
                Poll::Pending if over.is_some() => {
                    Poll::Ready(Err(h2::Error::from(Reason::NO_ERROR).into()))
                }
                work => work,
            }
        })
        .await
    }

    /// Says GOAWAY, as far as somebody takes it.
    pub(crate) async fn close(self, send: SendRequest<Bytes>, deadline: Instant) {
        drop(send);
        if self.over.is_none() {
            let _ = timeout_at(deadline.min(Instant::now() + GOODBYE), self.conn).await;
        }
    }

    /// What a check says of `e`.
    pub(crate) fn why(&self, e: &h2::Error) -> String {
        if self.first.get().starts_with(b"HTTP/1") {
            // checks.md §5.4
            return "http2: failed reading the frame payload: http2: frame too large, note that the frame \
                    header looked like an HTTP/1.1 header"
                .to_owned();
        }
        // Whoever asks can hear of the end later than the connection.
        let end = self.over.as_ref().and_then(|o| o.as_ref().err());
        let e = end.unwrap_or(e);
        let io = e.get_io().or_else(|| end.and_then(h2::Error::get_io));
        match io {
            // h2's own error for an end without a goodbye
            Some(io) if io.raw_os_error().is_none() && io.kind() == ErrorKind::BrokenPipe => {
                "EOF".to_owned()
            }
            Some(io) => tls_error(self.peer, io),
            // unsu text
            None => match e.reason() {
                Some(Reason::NO_ERROR) => "EOF".to_owned(),
                _ => format!("http2: {}", short(&e.to_string())),
            },
        }
    }
}

/// Connects, sends one PING, and says goodbye after the answer.
pub(crate) async fn run(
    net: &dyn Net,
    tls: &Connector,
    addr: &str,
    how: Option<&Tls>,
    deadline: Instant,
) -> State {
    match ping(net, tls, addr, how, deadline).await {
        Ok(()) => State {
            status: Status::Passing,
            output: "HTTP2 ping was successful".to_owned(),
        },
        Err(output) => State {
            status: Status::Critical,
            output,
        },
    }
}

async fn ping(
    net: &dyn Net,
    tls: &Connector,
    addr: &str,
    how: Option<&Tls>,
    deadline: Instant,
) -> Result<(), String> {
    let opened = open(net, tls, addr, how, Some(b"h2"), deadline).await;
    let opened = opened.map_err(|not| format!("Failed to dial to {addr}: {}", not.why))?;
    let failed = |why: &str| format!("HTTP2 ping failed: {why}");
    let late = |_| failed("context deadline exceeded");
    let http2 = timeout_at(deadline, Http2::new(opened)).await;
    let http2 = http2.map_err(late)?;
    let (mut http2, send) = http2.map_err(|why| failed(&why))?;
    let Some(mut pings) = http2.conn.ping_pong() else {
        return Err(failed("no PING"));
    };
    let pong = http2.run(pings.ping(Ping::opaque()));
    let pong = timeout_at(deadline, pong).await.map_err(late)?;
    pong.map_err(|e| failed(&http2.why(&e)))?;
    http2.close(send, deadline).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt as _;
    use tokio::time::sleep;

    use super::*;

    // req: CHK-001 (ruling M11-Q12)
    #[tokio::test]
    async fn a_server_that_is_gone_before_the_preface() {
        let (near, far) = tokio::io::duplex(8);
        drop(far);
        let opened = Opened {
            stream: Box::new(near),
            peer: SocketAddr::from(([127, 0, 0, 1], 1)),
            alpn: None,
        };
        let why = Http2::new(opened).await.err().unwrap();
        assert_eq!(why, "write tcp 127.0.0.1:1: write: broken pipe");
    }

    // req: CHK-001
    #[tokio::test(start_paused = true)]
    async fn a_goodbye_waits_a_moment_for_who_reads_late() {
        // It does not fit into the pipe, so somebody has to read.
        let (near, mut far) = tokio::io::duplex(8);
        let opened = Opened {
            stream: Box::new(near),
            peer: SocketAddr::from(([127, 0, 0, 1], 1)),
            alpn: None,
        };
        let reads = tokio::spawn(async move {
            let mut all = Vec::new();
            for _ in 0..500 {
                sleep(GOODBYE / 1000).await;
                let mut part = [0; 8];
                let read = far.read(&mut part).await.unwrap();
                all.extend_from_slice(&part[..read]);
            }
            all
        });
        let began = Instant::now();
        let (http2, send) = Http2::new(opened).await.unwrap();
        http2.close(send, began + Duration::from_secs(9)).await;
        assert!(began.elapsed() <= 2 * GOODBYE);
        let all = reads.await.unwrap();
        // RFC 9113 §3.4, §4.1: after the preface frames with their length, type 7 is GOAWAY.
        let mut rest = &all[24..];
        let mut types = Vec::new();
        while let [a, b, c, kind, ..] = rest {
            types.push(*kind);
            let length = u32::from_be_bytes([0, *a, *b, *c]);
            rest = &rest[9 + length as usize..];
        }
        assert_eq!(types.last(), Some(&7), "{types:?}");
    }
}
