//! Connections to servers whose failure shows that nothing was sent (ruling M9-Q5).

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use kiyome_rpc::{BoxIo, CallError, Net};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, ReadBuf};
use tokio::time::{Instant, timeout};
use tokio_rustls::{TlsConnector, rustls};
use tracing::warn;
use unsu_config::RpcTls;

/// The byte that asks for TLS (`rpc.md` §1).
const RPC_TLS: u8 = 0x03;

/// How long a server that could not be reached is not tried again (unsu value): the calls that waited
/// for the same connection fail with it, and do not try one after the other.
const AGAIN: Duration = Duration::from_millis(250);

/// The server could not be reached.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{why}")]
struct Unreached {
    kind: io::ErrorKind,
    why: String,
}

impl From<Unreached> for io::Error {
    fn from(e: Unreached) -> Self {
        Self::new(e.kind, e)
    }
}

/// Whether `e` came before any byte of the request was sent.
pub(crate) fn is_unsent(e: &CallError) -> bool {
    let CallError::Io(e) = e else {
        return false;
    };
    e.get_ref()
        .is_some_and(<dyn std::error::Error + Send + Sync>::is::<Unreached>)
}

/// `net`, with TLS if there is any. A failed connect gives an error that [`is_unsent`] knows.
#[derive(Clone)]
pub(crate) struct Dialler<N> {
    net: N,
    tls: Option<Arc<RpcTls>>,
    within: Duration,
    /// Why and when a server could not be reached the last time, by address.
    failed: Arc<Mutex<HashMap<String, (Instant, Unreached)>>>,
    /// When a [`Refused`] was logged the last time.
    said: Arc<Mutex<Option<Instant>>>,
}

/// How often the log says that servers want a certificate (unsu value).
const SAY_EVERY: Duration = Duration::from_secs(60);

/// Logs that the server `addr` refuses this agent, which has no certificate (ruling M9-Q4).
struct Refused {
    addr: String,
    said: Arc<Mutex<Option<Instant>>>,
}

impl Refused {
    fn note(&self, e: &io::Error) {
        let tls = e.get_ref().and_then(|e| e.downcast_ref::<rustls::Error>());
        let Some(rustls::Error::AlertReceived(alert)) = tls else {
            return;
        };
        let mut said = self.said.lock().unwrap_or_else(PoisonError::into_inner);
        if said.is_none_or(|at| at.elapsed() >= SAY_EVERY) {
            *said = Some(Instant::now());
            // unsu text
            warn!(
                server = self.addr,
                ?alert,
                "the server refuses the TLS connection, and this agent has no certificate: set \
                 cert_file and key_file of tls.internal_rpc"
            );
        }
    }
}

/// A TLS connection without a certificate. With TLS 1.3 a server refuses it only after the
/// handshake, so the reader is the first to know.
struct Bare<S> {
    io: S,
    refused: Refused,
}

impl<S: AsyncRead + Unpin> AsyncRead for Bare<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let read = Pin::new(&mut self.io).poll_read(cx, buf);
        if let Poll::Ready(Err(e)) = &read {
            self.refused.note(e);
        }
        read
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Bare<S> {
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

impl<N: Net> Dialler<N> {
    /// Connects `within` that time.
    pub(crate) fn new(net: N, tls: Option<RpcTls>, within: Duration) -> Self {
        Self {
            net,
            tls: tls.map(Arc::new),
            within,
            failed: Arc::default(),
            said: Arc::default(),
        }
    }

    /// Opens a connection; a server that ends it for want of a certificate is named in the log.
    async fn open(&self, addr: &str) -> io::Result<BoxIo> {
        let mut io = self.net.connect(addr).await?;
        let Some(tls) = &self.tls else {
            return Ok(Box::new(io));
        };
        io.write_all(&[RPC_TLS]).await?;
        let connector = TlsConnector::from(Arc::clone(&tls.client));
        if tls.client.client_auth_cert_resolver.has_certs() {
            let io = connector.connect(tls.server_name.clone(), io).await?;
            return Ok(Box::new(io));
        }
        let refused = Refused {
            addr: addr.to_owned(),
            said: Arc::clone(&self.said),
        };
        let io = connector.connect(tls.server_name.clone(), io).await;
        let io = io.inspect_err(|e| refused.note(e))?;
        Ok(Box::new(Bare { io, refused }))
    }
}

impl<N: Net> Net for Dialler<N> {
    type Stream = BoxIo;
    type Listener = N::Listener;

    async fn accept(&self, l: &Self::Listener) -> io::Result<(BoxIo, SocketAddr)> {
        let (io, peer) = self.net.accept(l).await?;
        Ok((Box::new(io), peer))
    }

    async fn connect(&self, addr: &str) -> io::Result<BoxIo> {
        let last = {
            let failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
            failed.get(addr).cloned()
        };
        if let Some((at, why)) = last
            && at.elapsed() < AGAIN
        {
            return Err(why.into());
        }
        let opened = timeout(self.within, self.open(addr)).await;
        // unsu text
        let late = |_| Err(io::Error::new(io::ErrorKind::TimedOut, "connect timed out"));
        opened.unwrap_or_else(late).map_err(|e| {
            // Without the number of the error: `Error::may_have_been_done` of unsu-api takes a text
            // with one for that of a connection that was lost.
            let text = e.to_string();
            let text = text.split(" (os error").next().unwrap_or_default();
            let why = Unreached {
                kind: e.kind(),
                why: format!("{addr}: {text}"),
            };
            let mut failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
            // Servers come and go; none that is asked now is missed.
            failed.retain(|_, (at, _)| at.elapsed() < AGAIN);
            failed.insert(addr.to_owned(), (Instant::now(), why.clone()));
            why.into()
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::DuplexStream;

    use super::*;

    /// Refuses `b`, never answers `c`, and counts the attempts.
    #[derive(Clone, Default)]
    struct Fake(Arc<AtomicUsize>);

    impl Net for Fake {
        type Stream = DuplexStream;
        type Listener = ();

        async fn accept(&self, (): &()) -> io::Result<(DuplexStream, SocketAddr)> {
            std::future::pending().await
        }

        async fn connect(&self, addr: &str) -> io::Result<DuplexStream> {
            self.0.fetch_add(1, Ordering::SeqCst);
            match addr {
                "b" => Err(io::Error::from_raw_os_error(111)),
                "c" => std::future::pending().await,
                _ => Ok(tokio::io::duplex(8).0),
            }
        }
    }

    // req: WIRE-002 (ruling M9-Q5)
    #[tokio::test(start_paused = true)]
    async fn a_failed_connect_is_known_and_not_repeated_at_once() {
        let net = Fake::default();
        let second = Duration::from_secs(1);
        let dialler = Dialler::new(net.clone(), None, second);
        let count = || net.0.load(Ordering::SeqCst);
        assert!(dialler.connect("a").await.is_ok());
        for (addr, why, took) in [
            ("b", "b: Connection refused", Duration::ZERO),
            ("c", "c: connect timed out", second),
        ] {
            let (before, start) = (count(), Instant::now());
            for _ in 0..300 {
                let e = CallError::Io(dialler.connect(addr).await.err().unwrap());
                assert!(is_unsent(&e));
                assert_eq!(e.to_string(), why);
            }
            assert_eq!((count() - before, start.elapsed()), (1, took));
            tokio::time::sleep(AGAIN).await;
            assert!(dialler.connect(addr).await.is_err());
            assert_eq!(count() - before, 2);
        }
        // What the pool itself says may come after the request was sent.
        assert!(!is_unsent(&CallError::Io(
            io::ErrorKind::UnexpectedEof.into()
        )));
        assert!(!is_unsent(&CallError::Timeout));
    }
}
