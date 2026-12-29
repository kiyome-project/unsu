//! `/v1/snapshot` (`http-api.md` §7.5).

use std::fs::File;
use std::io::{self, Seek};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use reqwest::Method;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, Take};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};
use tokio_util::io::ReaderStream;

use crate::client::{Body, SNAPSHOT, dc};
use crate::error::os_text;
use crate::{Client, Error, Query};

/// Without a byte for so long a transfer ends. As a whole it may take any time (ruling M7-Q14).
const SILENCE: Duration = Duration::from_mins(15);

/// What the reading of a file has come to.
#[derive(Default)]
struct Progress {
    read: Notify,
    failed: OnceLock<String>,
}

/// Says after each read that there was one, and keeps the error that ends the request.
struct Watched(Take<tokio::fs::File>, Arc<Progress>);

impl AsyncRead for Watched {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.1.read.notify_one();
        let before = buf.filled().len();
        let read = ready!(Pin::new(&mut self.0).poll_read(cx, buf));
        let short = self.0.limit() > 0 && buf.filled().len() == before;
        let read = read.and_then(|()| {
            let why = "the file is shorter than it was";
            if short {
                Err(io::Error::other(why))
            } else {
                Ok(())
            }
        });
        if let Err(e) = &read {
            let _ = self.1.failed.set(os_text(e));
        }
        Poll::Ready(read)
    }
}

impl Client {
    /// Writes a snapshot of the state to `to` and gives its index. The bytes are as the server sent
    /// them: whether they are a whole archive has to be read there.
    ///
    /// # Errors
    /// Any of [`Error`]. [`Error::File`] once the server has said yes: `to` does not take the bytes,
    /// or not all of them come. Then `to` may hold a part of a snapshot.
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
        let cut = |e: Error| Error::File(e.to_string());
        loop {
            let next = timeout(SILENCE, answer.chunk()).await;
            let next = next.map_err(silent).and_then(|next| next);
            let Some(bytes) = next.map_err(cut)? else {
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
    /// Any of [`Error`]; look at [`Error::may_have_been_done`]. [`Error::File`] if `file` cannot be
    /// read up to `len`: no server gets a whole request then.
    pub async fn snapshot_restore(
        &self,
        mut file: File,
        len: u64,
        query: &Query,
    ) -> Result<(), Error> {
        file.rewind().map_err(|e| Error::File(os_text(&e)))?;
        let progress = Arc::new(Progress::default());
        let file = tokio::fs::File::from_std(file).take(len);
        let stream = ReaderStream::with_capacity(Watched(file, Arc::clone(&progress)), 1 << 16);
        let body = Body::Stream(reqwest::Body::wrap_stream(stream), len);
        // `-stale` has no effect (ruling M7-Q26).
        let query = dc(query.dc.as_deref());
        let answer = self.call(Method::PUT, SNAPSHOT, query, body, None);
        tokio::pin!(answer);
        let answer = loop {
            tokio::select! {
                answer = &mut answer => break answer,
                () = progress.read.notified() => {}
                () = sleep(SILENCE) => return Err(self.silent("Put")),
            }
        };
        match (answer, progress.failed.get()) {
            (Err(_), Some(why)) => Err(Error::File(why.clone())),
            (answer, _) => answer?.empty().await,
        }
    }
}
