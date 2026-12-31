//! The refusals that wait for a client to take them from its socket (ruling M10-Q25). They are headers
//! alone, which no window holds back, so nothing more is read from the connection while many wait:
//! whoever reads them is heard again, and the PING ends one that does not. HTTP/2 does not say when
//! they are out, so the frames are read on their way to the socket.
//!
//! A client that stops reading while it cannot write either, as one made with `h2` does when it has
//! to answer a PING, is ended with those that do not read. That takes more calls at once than the
//! buffers of the sockets hold.

use std::collections::HashMap;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker, ready};

use kiyome_rpc::BoxIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::oneshot;

/// How many refusals may wait before nothing more is read (unsu value).
// ruling: M10-Q25
pub(crate) const MOST: usize = 64;

/// The most bytes that are read before the calls in them are looked at (unsu value): some 100 calls.
// ruling: M10-Q25
const FEW: usize = 1 << 10;

// RFC 9113 §4.1, §6.2.
const HEAD: usize = 9;
const HEADERS: u8 = 1;
const END_STREAM: u8 = 1;

/// The refusals of a connection that wait, and whether it is read from.
#[derive(Default)]
pub(crate) struct Unread(Mutex<State>);

#[derive(Default)]
struct State {
    /// By stream, each with who waits for it.
    refused: HashMap<u32, oneshot::Sender<()>>,
    /// Who wants to read as soon as fewer wait.
    reader: Option<Waker>,
    /// Whether [`FEW`] bytes and [`MOST`] refusals are the limit.
    limited: bool,
    /// Whether something was read that nobody has looked at.
    read: bool,
}

impl Unread {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts the refusal of `stream`, once. What comes back ends when the socket has taken it.
    pub(crate) fn add(&self, stream: u32) -> oneshot::Receiver<()> {
        let (out, taken) = oneshot::channel();
        self.lock().refused.insert(stream, out);
        taken
    }

    /// It is out, or never will be.
    pub(crate) fn remove(&self, stream: u32) {
        let mut state = self.lock();
        state.refused.remove(&stream);
        if state.refused.len() <= MOST
            && let Some(reader) = state.reader.take()
        {
            reader.wake();
        }
    }

    /// Whether the limits hold from now on. Without them all is read at once.
    pub(crate) fn limit(&self, limited: bool) {
        self.lock().limited = limited;
    }

    /// All calls that came were looked at. Whether something was read since the last time: then
    /// nothing wakes the connection for the rest, and it has to be polled again.
    pub(crate) fn go_on(&self) -> bool {
        std::mem::take(&mut self.lock().read)
    }
}

/// The socket of a connection.
pub(crate) struct Watched {
    io: BoxIo,
    unread: Arc<Unread>,
    /// What went out of the head of a frame.
    head: Vec<u8>,
    /// What is left of the frame after its head.
    payload: usize,
}

impl Watched {
    pub(crate) fn new(io: BoxIo, unread: Arc<Unread>) -> Self {
        Self {
            io,
            unread,
            head: Vec::with_capacity(HEAD),
            payload: 0,
        }
    }

    /// The socket took `bytes`.
    fn took(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let (payload, rest) = bytes.split_at(self.payload.min(bytes.len()));
            self.payload -= payload.len();
            let (head, rest) = rest.split_at((HEAD - self.head.len()).min(rest.len()));
            self.head.extend_from_slice(head);
            bytes = rest;
            if let [a, b, c, kind, flags, ref stream @ ..] = self.head[..]
                && let Ok(stream) = stream.try_into()
            {
                self.payload = u32::from_be_bytes([0, a, b, c]) as usize;
                if kind == HEADERS && flags & END_STREAM != 0 {
                    self.unread.remove(u32::from_be_bytes(stream));
                }
                self.head.clear();
            }
        }
    }
}

impl AsyncRead for Watched {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        {
            let mut state = self.unread.lock();
            if !state.limited {
                drop(state);
                return Pin::new(&mut self.io).poll_read(cx, buf);
            }
            if state.read {
                // `Unread::go_on` asks again.
                return Poll::Pending;
            }
            if state.refused.len() > MOST {
                state.reader = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
        let mut few = [0; FEW];
        let most = buf.remaining().min(FEW);
        let mut few = ReadBuf::new(few.get_mut(..most).unwrap_or_default());
        ready!(Pin::new(&mut self.io).poll_read(cx, &mut few))?;
        buf.put_slice(few.filled());
        self.unread.lock().read = !few.filled().is_empty();
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Watched {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        if let Poll::Ready(Ok(mut left)) = written {
            for buf in bufs {
                let (took, _) = buf.split_at(left.min(buf.len()));
                self.took(took);
                left -= took.len();
            }
        }
        written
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::time::timeout;

    use super::*;

    // req: WIRE-007, ARC-6
    #[tokio::test(start_paused = true)]
    async fn reading_goes_on_when_fewer_refusals_wait() {
        let (io, mut client) = tokio::io::duplex(1 << 20);
        let unread = Arc::new(Unread::default());
        let mut io = Watched::new(Box::new(io), Arc::clone(&unread));
        client.write_all(&[7; 5000]).await.unwrap();
        let mut bytes = [0; 2000];
        assert_eq!(io.read(&mut bytes).await.unwrap(), 2000, "no limit yet");
        unread.limit(true);
        assert_eq!(io.read(&mut bytes).await.unwrap(), FEW);
        // Not before all of that was looked at.
        let second = Duration::from_secs(1);
        assert!(timeout(second, io.read(&mut bytes)).await.is_err());
        assert!(unread.go_on() && !unread.go_on());
        for stream in 0..=64 {
            unread.add(stream);
        }
        let reading = tokio::spawn(async move { io.read(&mut bytes).await.unwrap() });
        tokio::task::yield_now().await;
        assert!(!reading.is_finished());
        unread.remove(7);
        assert_eq!(timeout(second, reading).await.unwrap().unwrap(), FEW);
    }

    // req: WIRE-007, ARC-6
    #[test]
    fn frames_are_found_wherever_they_are_cut() {
        let frame = |kind: u8, flags: u8, stream: u32, length: u8| {
            let mut frame = vec![0, 0, length, kind, flags];
            frame.extend(stream.to_be_bytes());
            // What looks like the head of a refusal.
            frame.extend(
                [0, 0, 0, HEADERS, END_STREAM, 0, 0, 0, 9]
                    .iter()
                    .cycle()
                    .take(length.into()),
            );
            frame
        };
        // SETTINGS, refusals with and without END_HEADERS, a CONTINUATION, a response that goes on,
        // DATA with its end, trailers of a stream that is not counted, a refusal.
        let frames = [
            frame(4, 0, 0, 0),
            frame(HEADERS, 5, 1, 30),
            frame(HEADERS, 1, 3, 9),
            frame(9, 4, 3, 100),
            frame(HEADERS, 4, 5, 18),
            frame(0, 1, 5, 200),
            frame(HEADERS, 5, 7, 27),
            frame(HEADERS, 5, 258, 0),
        ]
        .concat();
        for size in 1..=frames.len() {
            let unread = Arc::new(Unread::default());
            for stream in [1, 3, 5, 9, 258] {
                unread.add(stream);
            }
            let mut io = Watched::new(Box::new(tokio::io::empty()), Arc::clone(&unread));
            for part in frames.chunks(size) {
                io.took(part);
            }
            let mut left: Vec<_> = unread.lock().refused.keys().copied().collect();
            left.sort_unstable();
            assert_eq!(left, [5, 9], "{size}");
            assert!(io.head.is_empty() && io.payload == 0);
        }
    }
}
