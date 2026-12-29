//! `/v1/snapshot` (`http-api.md` §7.5).

use std::fs::File;
use std::io::{self, Seek};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use reqwest::Method;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};
use tokio_util::io::ReaderStream;

use crate::client::{Body, SNAPSHOT, dc};
use crate::error::os_text;
use crate::{Client, Error, Query};

/// Without a byte for so long a transfer ends. As a whole it may take any time (ruling M7-Q14).
const SILENCE: Duration = Duration::from_mins(15);

/// Says after each read that there was one.
struct Watched<R>(R, Arc<Notify>);

impl<R: AsyncRead + Unpin> AsyncRead for Watched<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.1.notify_one();
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl Client {
    /// Writes a snapshot of the state to `to` and gives its index. The bytes are as the server sent
    /// them: whether they are a whole archive has to be read there.
    ///
    /// # Errors
    /// Any of [`Error`]. [`Error::File`] if `to` does not take the bytes. After an error `to` may
    /// hold a part of a snapshot.
    pub async fn snapshot_save(
        &self,
        query: &Query,
        mut to: impl AsyncWrite + Unpin,
    ) -> Result<u64, Error> {
        let silent = |_| self.silent("Get");
        let answer = self.call(Method::GET, SNAPSHOT, query.pairs(), Body::None, None);
        let mut answer = timeout(SILENCE, answer).await.map_err(silent)??;
        let index = answer.index();
        let index =
            index.ok_or_else(|| Error::Decode(format!("{}: no X-Consul-Index", answer.what())))?;
        let failed = |e: io::Error| Error::File(os_text(&e));
        loop {
            let next = timeout(SILENCE, answer.chunk()).await;
            let Some(bytes) = next.map_err(silent)?? else {
                break;
            };
            to.write_all(&bytes).await.map_err(failed)?;
        }
        to.flush().await.map_err(failed)?;
        Ok(index)
    }

    /// Replaces the state of the datacenter by the snapshot in the first `len` bytes of `file`.
    ///
    /// # Errors
    /// Any of [`Error`]; look at [`Error::may_have_been_done`].
    pub async fn snapshot_restore(
        &self,
        mut file: File,
        len: u64,
        query: &Query,
    ) -> Result<(), Error> {
        file.rewind().map_err(|e| Error::File(os_text(&e)))?;
        let read = Arc::new(Notify::new());
        let file = tokio::fs::File::from_std(file).take(len);
        let stream = ReaderStream::with_capacity(Watched(file, Arc::clone(&read)), 1 << 16);
        let body = Body::Stream(reqwest::Body::wrap_stream(stream), len);
        // `-stale` has no effect (ruling M7-Q26).
        let query = dc(query.dc.as_deref());
        let answer = self.call(Method::PUT, SNAPSHOT, query, body, None);
        tokio::pin!(answer);
        loop {
            tokio::select! {
                answer = &mut answer => return answer.map(drop),
                () = read.notified() => {}
                () = sleep(SILENCE) => return Err(self.silent("Put")),
            }
        }
    }
}
