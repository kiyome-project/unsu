//! The refusals that a client has not taken from its socket (ruling M10-Q23). They are headers alone,
//! which no window holds back, and HTTP/2 does not say when they are out: so the frames are read on
//! their way to the socket.

use std::collections::HashMap;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use kiyome_rpc::BoxIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::oneshot;
use tokio::task::coop::has_budget_remaining;

/// The most refusals that may wait for a client that takes nothing (unsu value).
// ruling: M10-Q23
const MOST: usize = 256;

// RFC 9113 §4.1, §6.2.
const HEAD: usize = 9;
const HEADERS: u8 = 1;
const END_STREAM: u8 = 1;

/// The streams of a connection whose refusal waits, each with who waits for it.
#[derive(Default)]
pub(crate) struct Unread(Mutex<HashMap<u32, oneshot::Sender<()>>>);

impl Unread {
    fn lock(&self) -> MutexGuard<'_, HashMap<u32, oneshot::Sender<()>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts the refusal of `stream`. What comes back ends when the socket has taken it.
    pub(crate) fn add(&self, stream: u32) -> oneshot::Receiver<()> {
        let (out, taken) = oneshot::channel();
        self.lock().insert(stream, out);
        taken
    }

    /// It is out, or never will be.
    pub(crate) fn remove(&self, stream: u32) {
        self.lock().remove(&stream);
    }
}

/// The socket of a connection. It fails when it takes nothing more and more than [`MOST`] refusals wait.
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

    /// Whether the client is to be cut off, as `written` says that the socket is full.
    fn check(&self, written: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        // Without a budget the socket was not asked.
        if written.is_pending() && has_budget_remaining() && self.unread.lock().len() > MOST {
            // unsu text
            let text = format!("the client does not read: more than {MOST} refusals wait");
            return Poll::Ready(Err(io::Error::other(text)));
        }
        written
    }
}

impl AsyncRead for Watched {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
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
        self.check(written)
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
