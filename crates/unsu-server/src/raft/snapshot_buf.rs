//! A snapshot as openraft moves it: received into memory (ruling M4c-Q15), or sent from the files
//! of its pair (ruling M4d-Q101).

use std::fs;
use std::io::{self, Cursor, ErrorKind, Read as _, Seek as _, SeekFrom};
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};

/// A snapshot in memory, never longer than its `max`, or one that is read from files. openraft
/// seeks to each chunk's offset before writing it, so the bound is on the position a seek or a
/// write reaches. Neither may pass the current end: the buffer grows only with bytes received,
/// never by a gap (ruling M4c-Q53).
#[derive(Debug)]
pub struct SnapshotBuf {
    inner: Inner,
    max: u64,
}

#[derive(Debug)]
enum Inner {
    Memory(Cursor<Vec<u8>>),
    Files(Files),
}

/// The files of a pair, read as one.
#[derive(Debug)]
struct Files {
    archive: File,
    archive_len: u64,
    stage: Option<File>,
    len: u64,
    pos: u64,
}

impl SnapshotBuf {
    /// An empty buffer that holds at most `max` bytes.
    #[must_use]
    pub fn new(max: u64) -> Self {
        Self {
            inner: Inner::Memory(Cursor::new(Vec::new())),
            max,
        }
    }

    /// The snapshot in `archive` and the staged bytes in `stage`, both open at their start: read
    /// as one, on tokio's blocking pool. A write to it is an error.
    pub(crate) fn from_files(archive: fs::File, stage: Option<fs::File>) -> io::Result<Self> {
        let archive_len = archive.metadata()?.len();
        let stage_len = stage
            .as_ref()
            .map_or(Ok(0), |f| f.metadata().map(|m| m.len()))?;
        let len = archive_len.saturating_add(stage_len);
        Ok(Self {
            inner: Inner::Files(Files {
                archive: File::from_std(archive),
                archive_len,
                stage: stage.map(File::from_std),
                len,
                pos: 0,
            }),
            max: len,
        })
    }

    /// The most bytes it holds.
    #[must_use]
    pub fn max(&self) -> u64 {
        self.max
    }

    /// All its bytes. Reads files to their end: call it off the async workers.
    ///
    /// # Errors
    /// When a file cannot be read, or a read of it is under way.
    pub fn into_inner(self) -> io::Result<Vec<u8>> {
        let files = match self.inner {
            Inner::Memory(data) => return Ok(data.into_inner()),
            Inner::Files(files) => files,
        };
        // One allocation, not a doubling `Vec`.
        let mut data = Vec::with_capacity(usize::try_from(files.len).unwrap_or(0));
        for file in [Some(files.archive), files.stage].into_iter().flatten() {
            let mut file = file
                .try_into_std()
                .map_err(|_| io::Error::from(ErrorKind::ResourceBusy))?;
            file.rewind()?;
            file.read_to_end(&mut data)?;
        }
        Ok(data)
    }

    /// The end and the position.
    fn end_and_position(&self) -> (u64, u64) {
        match &self.inner {
            Inner::Memory(c) => (len(c), c.position()),
            Inner::Files(f) => (f.len, f.pos),
        }
    }
}

/// The bytes in `c`.
fn len(c: &Cursor<Vec<u8>>) -> u64 {
    u64::try_from(c.get_ref().len()).unwrap_or(u64::MAX)
}

impl Files {
    fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let file = match &mut self.stage {
            Some(stage) if self.pos >= self.archive_len => stage,
            _ => &mut self.archive,
        };
        let before = buf.filled().len();
        ready!(Pin::new(file).poll_read(cx, buf))?;
        let read = buf.filled().len() - before;
        // openraft would send empty chunks without end.
        if read == 0 && buf.remaining() > 0 && self.pos < self.len {
            return Poll::Ready(Err(ErrorKind::UnexpectedEof.into()));
        }
        self.pos += read as u64;
        Poll::Ready(Ok(()))
    }

    fn start_seek(&mut self, to: u64) -> io::Result<()> {
        let in_archive = to.min(self.archive_len);
        Pin::new(&mut self.archive).start_seek(SeekFrom::Start(in_archive))?;
        if let Some(stage) = &mut self.stage {
            Pin::new(stage).start_seek(SeekFrom::Start(to - in_archive))?;
        }
        self.pos = to;
        Ok(())
    }

    fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        ready!(Pin::new(&mut self.archive).poll_complete(cx))?;
        if let Some(stage) = &mut self.stage {
            ready!(Pin::new(stage).poll_complete(cx))?;
        }
        Poll::Ready(Ok(self.pos))
    }
}

impl AsyncRead for SnapshotBuf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.get_mut().inner {
            Inner::Memory(data) => Pin::new(data).poll_read(cx, buf),
            Inner::Files(files) => files.poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for SnapshotBuf {
    /// Refuses, writing nothing, a write that would start past the end or
    /// end past `max`, and any write to files.
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let Inner::Memory(data) = &mut this.inner else {
            return Poll::Ready(Err(io::Error::new(
                ErrorKind::Unsupported,
                "write to a snapshot that is read from files",
            )));
        };
        // ruling: M4c-Q53: a gap would be zero-filled by the cursor.
        if data.position() > len(data) {
            return Poll::Ready(Err(io::Error::new(
                ErrorKind::InvalidInput,
                "snapshot write past its end",
            )));
        }
        let end = u64::try_from(buf.len())
            .ok()
            .and_then(|len| data.position().checked_add(len));
        if end.is_none_or(|end| end > this.max) {
            return Poll::Ready(Err(io::Error::new(
                ErrorKind::FileTooLarge,
                format!("snapshot is larger than {} bytes", this.max),
            )));
        }
        Pin::new(data).poll_write(cx, buf)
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
        let (end, now) = this.end_and_position();
        let target = match position {
            SeekFrom::Start(p) => Some(p),
            SeekFrom::End(off) => end.checked_add_signed(off),
            SeekFrom::Current(off) => now.checked_add_signed(off),
        };
        let Some(target) = target.filter(|t| *t <= end) else {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("snapshot seek past its end at {end} bytes"),
            ));
        };
        match &mut this.inner {
            Inner::Memory(data) => Pin::new(data).start_seek(position),
            Inner::Files(files) => files.start_seek(target),
        }
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        match &mut self.get_mut().inner {
            Inner::Memory(data) => Pin::new(data).poll_complete(cx),
            Inner::Files(files) => files.poll_complete(cx),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use std::path::Path;

    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _, AsyncWriteExt as _};

    use super::*;

    /// `bytes` in a file of `dir`, open at its start.
    fn file(dir: &Path, name: &str, bytes: &[u8]) -> fs::File {
        fs::write(dir.join(name), bytes).unwrap();
        fs::File::open(dir.join(name)).unwrap()
    }

    // req: RFT-003
    #[tokio::test]
    async fn file_buffer_reads_and_seeks_across_both_files() {
        let tmp = tempfile::tempdir().unwrap();
        let all: Vec<u8> = (0..=255).collect();
        for at in [0, 1, 100, 256] {
            let open = || {
                let archive = file(tmp.path(), "archive", &all[..at]);
                let stage = file(tmp.path(), "stage", &all[at..]);
                SnapshotBuf::from_files(archive, (at < 256).then_some(stage)).unwrap()
            };
            let mut buf = open();
            assert_eq!(buf.max(), 256);
            let mut read = Vec::new();
            buf.read_to_end(&mut read).await.unwrap();
            assert_eq!(read, all, "{at}");
            // As openraft sends it: the end, then a seek before each chunk.
            for size in [1, 7, 99, 256, 300] {
                assert_eq!(buf.seek(SeekFrom::End(0)).await.unwrap(), 256);
                for (i, chunk) in all.chunks(size).enumerate() {
                    let offset = (i * size) as u64;
                    assert_eq!(buf.seek(SeekFrom::Start(offset)).await.unwrap(), offset);
                    let mut read = Vec::with_capacity(size);
                    while read.len() < read.capacity() && buf.read_buf(&mut read).await.unwrap() > 0
                    {
                    }
                    assert_eq!(read, chunk, "{at}, {size}, {i}");
                }
            }
            // Relative to where the last read ended.
            buf.seek(SeekFrom::Start(90)).await.unwrap();
            buf.read_exact(&mut [0; 20]).await.unwrap();
            assert_eq!(buf.seek(SeekFrom::Current(-15)).await.unwrap(), 95);
            assert_eq!(buf.read_u8().await.unwrap(), 95);
            let past = buf.seek(SeekFrom::Start(257)).await.unwrap_err();
            assert_eq!(past.kind(), ErrorKind::InvalidInput);
            // From the start, wherever it was read to.
            assert_eq!(buf.into_inner().unwrap(), all, "{at}");
        }
    }

    // req: RFT-003
    #[tokio::test]
    async fn writing_to_a_file_buffer_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let archive = file(tmp.path(), "archive", b"abc");
        let mut buf = SnapshotBuf::from_files(archive, None).unwrap();
        let e = buf.write_all(b"x").await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Unsupported);
        assert_eq!(buf.into_inner().unwrap(), b"abc");
    }

    // req: RFT-003, ARC-6
    #[tokio::test]
    async fn a_file_that_was_cut_is_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        let archive = file(tmp.path(), "archive", b"abc");
        let mut buf = SnapshotBuf::from_files(archive, None).unwrap();
        fs::write(tmp.path().join("archive"), b"a").unwrap();
        let e = buf.read_to_end(&mut Vec::new()).await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::UnexpectedEof);
    }
}
