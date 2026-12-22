//! The buffer a snapshot is received into (ruling M4c-Q15).

use std::io::{self, Cursor, ErrorKind, SeekFrom};
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};

/// A snapshot in memory, never longer than its `max`. openraft seeks to
/// each chunk's offset before writing it, so the bound is on the position
/// a seek or a write reaches. Neither may pass the current end: the buffer
/// grows only with bytes received, never by a gap (ruling M4c-Q53).
#[derive(Debug)]
pub struct SnapshotBuf {
    inner: Cursor<Vec<u8>>,
    max: u64,
}

impl SnapshotBuf {
    /// An empty buffer that holds at most `max` bytes.
    #[must_use]
    pub fn new(max: u64) -> Self {
        Self {
            inner: Cursor::new(Vec::new()),
            max,
        }
    }

    /// A buffer to read `data` from.
    pub(crate) fn from_vec(data: Vec<u8>) -> Self {
        Self {
            inner: Cursor::new(data),
            max: u64::MAX,
        }
    }

    /// The most bytes it holds.
    #[must_use]
    pub fn max(&self) -> u64 {
        self.max
    }

    /// The bytes written.
    #[must_use]
    pub fn into_inner(self) -> Vec<u8> {
        self.inner.into_inner()
    }
}

/// The bytes in `c`.
fn len(c: &Cursor<Vec<u8>>) -> u64 {
    u64::try_from(c.get_ref().len()).unwrap_or(u64::MAX)
}

impl AsyncRead for SnapshotBuf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for SnapshotBuf {
    /// Refuses, writing nothing, a write that would start past the end or
    /// end past `max`.
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        // ruling: M4c-Q53: a gap would be zero-filled by the cursor.
        if this.inner.position() > len(&this.inner) {
            return Poll::Ready(Err(io::Error::new(
                ErrorKind::InvalidInput,
                "snapshot write past its end",
            )));
        }
        let end = u64::try_from(buf.len())
            .ok()
            .and_then(|len| this.inner.position().checked_add(len));
        if end.is_none_or(|end| end > this.max) {
            return Poll::Ready(Err(io::Error::new(
                ErrorKind::FileTooLarge,
                format!("snapshot is larger than {} bytes", this.max),
            )));
        }
        Pin::new(&mut this.inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for SnapshotBuf {
    /// Refuses a seek past the current end (ruling M4c-Q53), which is
    /// never past `max`.
    fn start_seek(self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        let this = self.get_mut();
        let end = len(&this.inner);
        let target = match position {
            SeekFrom::Start(p) => Some(p),
            SeekFrom::End(off) => end.checked_add_signed(off),
            SeekFrom::Current(off) => this.inner.position().checked_add_signed(off),
        };
        if target.is_none_or(|t| t > end) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("snapshot seek past its end at {end} bytes"),
            ));
        }
        Pin::new(&mut this.inner).start_seek(position)
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Pin::new(&mut self.get_mut().inner).poll_complete(cx)
    }
}
