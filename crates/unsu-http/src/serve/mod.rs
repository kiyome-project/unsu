//! The listeners (rulings M5-Q12 to Q15): each accepts in a task of its own, and each connection
//! has one, which holds its place among those of its client.
//!
//! hyper answers some requests itself, without a body, without `response_headers` and without a
//! line in the log above DEBUG, and closes:
//! - 431 for a request line and headers of more than 65 536 bytes together (ruling M5-Q75) or of
//!   more than 100 lines, where Consul takes 1 052 672 bytes and any number of lines (http-api.md
//!   §9.12), and for a `Content-Length` of 18446744073709551615 or one less;
//! - 400 for what is no HTTP/1.0 or 1.1, and for a raw `<`, `>`, `` ` ``, control character or
//!   byte that is no UTF-8 in the target, where Consul has a text or takes them (§9.3, §9.9);
//! - 400 for a body whose end nobody can tell: a `Transfer-Encoding` that does not end in
//!   `chunked`, where Consul has a 501, and a `Content-Length` that is no number or differs from
//!   a second one (§9.23). A `Transfer-Encoding` that ends in `chunked` and says more is refused
//!   here, as Consul does.
//!
//! A chunked body closes the connection behind the answer, also one that was read whole, where
//! Consul goes on serving it (§9.24): nothing here sees where such a body ends.
//!
//! It closes without an answer when it reads the preface of HTTP/2, where Consul has a 400 (§9.9),
//! and when the client closes its sending side behind a whole request before the answer is there.
//! With hyper's `half_close` it would answer then, but a blocked read would outlive its client.

mod timed;

pub(crate) use self::timed::NoDeadline;

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::http::{HeaderValue, Request, header};
use hyper::body::{Frame, Incoming, SizeHint};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};
use tokio_rustls::{TlsAcceptor, rustls};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tower::ServiceExt as _;
use tracing::{debug, warn};
use unsu_config::Live;
use unsu_server::{Conns, Full, Rare};

use self::timed::{Exchange, Timed};
use crate::conventions::{check_transfer_encoding, number_sign};
use crate::{Api, ConnInfo, router};

/// How long a request may still take when the API stops (ruling M5-Q15; Consul: 1 s, http-api.md
/// §9.11).
const GRACE: Duration = Duration::from_secs(5);
/// The time for all connections to end at the stop, a second more than each takes at the most.
/// Work that does not yield, as a filter on a very long text, keeps its connection from seeing
/// that its [`GRACE`] is over: it is left behind, and the end of the process cuts it.
const STOP_MAX: Duration = Duration::from_secs(6);
/// How long and how far a connection is read on behind an answer that did not wait for the whole
/// request (RFC 9112 §9.6; unsu values): a close at once can take the answer from a client that
/// still sends. Long enough for some MB from near by, and a client gains nothing by it that the
/// 10 s for a header do not give. The bytes count for what TLS costs.
const LINGER: Duration = Duration::from_secs(1);
const LINGER_MAX: u64 = 64 << 20;
/// The wait after a failed accept, doubled by each further one up to [`RETRY_MAX`] (unsu values).
const RETRY_MIN: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_secs(1);

/// What a client above the limit reads (http-api.md §9.8).
const TOO_MANY: &[u8] = b"HTTP/1.1 429 Too Many Requests\r\nContent-Type: text/plain\r\nContent-Length: 81\r\nConnection: close\r\n\r\nYour IP is issuing too many concurrent connections, please rate limit your calls\n";

/// What a client reads when all clients together are above theirs (ruling M5-Q39; unsu text).
const NO_ROOM: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: 50\r\nConnection: close\r\n\r\nToo many open connections, please try again later\n";

/// The most bytes of a request line and its headers (unsu value; ruling M5-Q75): they are held for
/// as long as a read blocks and count in no budget. A `?filter=` of 16 KiB fits, written as `%xx`.
const HEADERS_MAX: usize = 64 << 10;

/// The most connections of all clients together, however many files may be open (unsu value;
/// ruling M5-Q75): each may hold some 400 KiB, see the accepted risks of `unsu-server`.
const CONNS_MAX: u64 = 8192;

/// The connections of all clients together, where so many files may be open. The RPC port, Raft and
/// gossip need some as well (ruling M5-Q39).
fn all_conns(open_files: u64) -> u64 {
    (open_files / 2).min(CONNS_MAX)
}

/// A bound address of the API.
pub struct Listener {
    /// The socket.
    pub tcp: TcpListener,
    /// Set for HTTPS. Its ALPN names must be `http/1.1` alone, as `unsu_config::https_tls` has
    /// them: nothing else is spoken here (ruling M5-Q14).
    /// Each connection takes the one of its beginning.
    pub tls: Option<Live<rustls::ServerConfig>>,
}

/// The running listeners. Without [`HttpServer::shutdown`] they run on.
pub struct HttpServer {
    tasks: TaskTracker,
    stopping: CancellationToken,
}

impl HttpServer {
    /// Serves `api` on every listener.
    ///
    /// # Panics
    /// Outside of a tokio runtime.
    #[must_use]
    pub fn start(listeners: Vec<Listener>, api: Api) -> Self {
        let live = api.live.clone();
        let limits = ConnLimits {
            per_client: Arc::new(move || live.now().limits.http_max_conns_per_client),
            // The system does not refuse this; 1024 is its usual limit.
            all: all_conns(unsu_sys::open_files().unwrap_or(1024)),
            handshake: api.config.limits.https_handshake_timeout,
        };
        let stopping = api.stopping.clone();
        start_with(listeners, router(api), limits, stopping)
    }

    /// Stops accepting, lets blocked reads answer, gives the rest 5 s, then closes (ruling
    /// M5-Q15). Work that goes on for longer is not waited for. Cancels [`Api::stopping`].
    pub async fn shutdown(self) {
        self.stopping.cancel();
        self.tasks.close();
        if timeout(STOP_MAX, self.tasks.wait()).await.is_err() {
            warn!(
                requests = self.tasks.len(),
                "the API stops with requests still at work"
            );
        }
    }
}

/// What the config says about connections.
#[derive(Clone)]
pub(crate) struct ConnLimits {
    /// The connections of one client; 0 is no limit. Asked for each new one.
    pub per_client: Arc<dyn Fn() -> u32 + Send + Sync>,
    /// The connections of all clients.
    pub all: u64,
    /// The time for the TLS handshake.
    pub handshake: Duration,
}

/// Serves `app` on every listener until `stopping`.
pub(crate) fn start_with(
    listeners: Vec<Listener>,
    app: Router,
    limits: ConnLimits,
    stopping: CancellationToken,
) -> HttpServer {
    let tasks = TaskTracker::new();
    let accepting = Accepting {
        app,
        limits,
        conns: Conns::default(),
        tasks: tasks.clone(),
        stopping: stopping.clone(),
        errors: Rare::default(),
        too_many: Rare::default(),
        no_room: Rare::default(),
    };
    for listener in listeners {
        let (accepting, stopping) = (accepting.clone(), stopping.clone());
        tasks.spawn(async move { stopping.run_until_cancelled(accepting.run(listener)).await });
    }
    HttpServer { tasks, stopping }
}

/// What the accept loops share.
#[derive(Clone)]
struct Accepting {
    app: Router,
    limits: ConnLimits,
    conns: Conns,
    tasks: TaskTracker,
    stopping: CancellationToken,
    errors: Rare,
    too_many: Rare,
    no_room: Rare,
}

impl Accepting {
    async fn run(self, listener: Listener) {
        let mut wait = RETRY_MIN;
        loop {
            let (tcp, client) = match listener.tcp.accept().await {
                Ok(accepted) => accepted,
                Err(e) => {
                    if let Some(left_out) = self.errors.due() {
                        let on = listener.tcp.local_addr().ok();
                        warn!(left_out, ?on, "the API cannot accept a connection: {e}");
                    }
                    sleep(wait).await;
                    wait = (wait * 2).min(RETRY_MAX);
                    continue;
                }
            };
            wait = RETRY_MIN;
            let Ok(conn) = prepare(&tcp, client) else {
                continue;
            };
            let limits = &self.limits;
            let taken = self
                .conns
                .take(client.ip(), (limits.per_client)(), limits.all);
            let place = match taken {
                Ok(place) => place,
                Err(full) => {
                    let (whose, rare, answer) = match full {
                        Full::Client => ("one client", &self.too_many, TOO_MANY),
                        Full::All => ("all clients", &self.no_room, NO_ROOM),
                    };
                    if let Some(left_out) = rare.due() {
                        let client = conn.client();
                        warn!(left_out, %client, "refused: too many connections of {whose}");
                    }
                    // http-api.md §9.8; ruling: M5-Q13: before TLS there is nothing to say.
                    if listener.tls.is_none() {
                        // One write, for which the empty buffer of a new socket has room.
                        let _ = tcp.try_write(answer);
                    }
                    continue;
                }
            };
            let served = serve_conn(
                tcp,
                listener.tls.as_ref().map(Live::now),
                conn,
                self.app.clone(),
                limits.handshake,
                self.stopping.clone(),
            );
            self.tasks.spawn(async move {
                served.await;
                drop(place);
            });
        }
    }
}

/// Sets up an accepted socket, HTTP and HTTPS alike.
///
/// # Errors
/// The socket does not know its own address.
fn prepare(tcp: &TcpStream, client: SocketAddr) -> io::Result<ConnInfo> {
    // Else a small answer can wait for the client's delayed ACK. The socket works without it.
    let _ = tcp.set_nodelay(true);
    // ruling: M5-Q10: not the listener's address, which on `0.0.0.0` is not loopback.
    Ok(ConnInfo::new(client, tcp.local_addr()?))
}

/// Serves one connection, the TLS handshake included, until it ends or [`GRACE`] after
/// `stopping`.
pub(crate) async fn serve_conn<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    io: S,
    tls: Option<Arc<rustls::ServerConfig>>,
    conn: ConnInfo,
    app: Router,
    handshake: Duration,
    stopping: CancellationToken,
) {
    let Some(tls) = tls else {
        return serve_http(io, conn, app, stopping).await;
    };
    let accepting = timeout(handshake, TlsAcceptor::from(tls).accept(io));
    let client = conn.client();
    match stopping.run_until_cancelled(accepting).await {
        Some(Ok(Ok(io))) => serve_http(io, conn, app, stopping).await,
        Some(Ok(Err(e))) => debug!(%client, "TLS handshake failed: {e}"),
        Some(Err(_)) => debug!(%client, "TLS handshake timed out"),
        None => {}
    }
}

async fn serve_http<S: AsyncRead + AsyncWrite + Unpin>(
    io: S,
    conn: ConnInfo,
    app: Router,
    stopping: CancellationToken,
) {
    let (mut io, exchange) = Timed::new(io);
    let last = exchange.clone();
    let service = service_fn(move |mut request: Request<Incoming>| {
        // Here and not in the future: hyper calls this as soon as it has the header.
        let length = request.body().size_hint().exact();
        let is_cut = exchange.begin(length);
        request.extensions_mut().insert(conn);
        request
            .extensions_mut()
            .insert(NoDeadline(exchange.clone()));
        let (app, exchange) = (app.clone(), exchange.clone());
        async move {
            let mut answer = if let Err(refusal) = check_transfer_encoding(request.headers()) {
                refusal
            } else if is_cut {
                number_sign()
            } else {
                let Ok(answer) = app.oneshot(request).await;
                answer
            };
            if exchange.owes_body() {
                // ruling: M5-Q49. hyper would read once more and go on only if that was the rest,
                // and [`Timed`] does not see where a chunked body ends.
                let close = HeaderValue::from_static("close");
                answer.headers_mut().insert(header::CONNECTION, close);
            }
            exchange.answered();
            Ok::<_, Infallible>(answer.map(|body| Answer { body, exchange }))
        }
    });
    let served = http1::Builder::new()
        // The first is the border for headers; the second alone lets nearly twice that pass if it
        // comes at once. The second limits what hyper reads and keeps behind them, of the next
        // request, while this one is at work: up to some 400 KB without it.
        .max_header_size(HEADERS_MAX)
        .max_buf_size(HEADERS_MAX)
        // [`Timed`] has the timers.
        .header_read_timeout(None)
        // ruling: M5-Q27.
        .title_case_headers(true)
        .serve_connection(TokioIo::new(&mut io), service);
    let ended = {
        // Dropped with hyper's buffers at the end of this block.
        let mut served = pin!(served);
        tokio::select! {
            biased;
            () = stopping.cancelled() => {
                // Closes a silent or idle connection, others after their answer.
                served.as_mut().graceful_shutdown();
                timeout(GRACE, served).await.unwrap_or(Ok(()))
            }
            ended = served.as_mut() => ended,
        }
    };
    // hyper has ended the write side. It gives its own refusal of a header back as an error. The
    // preface of HTTP/2 is one too, but gets no answer.
    let is_early = ended.as_ref().map_or_else(
        |e| e.is_parse() && !e.is_parse_version_h2(),
        |()| last.owes_body(),
    );
    if is_early {
        let rest = timeout(LINGER, io.discard(LINGER_MAX));
        let _ = stopping.run_until_cancelled(rest).await;
    }
    if let Err(e) = ended {
        // hyper's errors do not quote what was sent.
        debug!(client = %conn.client(), "connection closed: {e}");
    }
}

/// The body of an answer. hyper drops it when it has the last of it, without polling an empty
/// one or any to its end; that is where the idle time begins.
struct Answer {
    body: Body,
    exchange: Exchange,
}

impl Drop for Answer {
    fn drop(&mut self) {
        self.exchange.end();
    }
}

impl HttpBody for Answer {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::io::{self, Read as _, Seek as _, Write as _};
    use std::net::{IpAddr, SocketAddr};
    use std::os::fd::OwnedFd;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use axum::Router;
    use axum::body::{Body, Bytes, to_bytes};
    use axum::extract::Extension;
    use axum::http::{StatusCode, Uri};
    use axum::response::{IntoResponse as _, Response};
    use http_body_util::{BodyExt as _, Full};
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
    use tokio::io::{
        AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, DuplexStream, duplex,
    };
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;
    use tokio::task::JoinHandle;
    use tokio::time::{Instant, Interval, interval, sleep, timeout};
    use tokio_rustls::TlsConnector;
    use tokio_rustls::client::TlsStream;
    use tokio_rustls::rustls::crypto::aws_lc_rs;
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    use tokio_rustls::rustls::server::WebPkiClientVerifier;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};
    use tokio_util::sync::CancellationToken;
    use unsu_config::Live;

    use super::{
        ConnLimits, HttpServer, Listener, NoDeadline, all_conns, prepare, serve_conn, start_with,
    };
    use crate::ConnInfo;
    use crate::body::tests::limits;
    use crate::body::{Cap, bytes};
    use crate::budget::{Charge, body_room};
    use crate::operate::{Feed, endless};

    /// 4 KiB each time.
    struct Every(Interval);

    impl Feed for Every {
        fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Arc<[u8]>>> {
            self.0
                .poll_tick(cx)
                .map(|_| Some(vec![b'x'; 4 << 10].into()))
        }
    }

    /// Counts the requests that wait for the stop.
    type Waiting = Arc<Semaphore>;

    /// After the seconds of the query: 1 MiB, or nothing, or the body of the request, of at most
    /// 1 KiB or as a value of the KV store, or `stopped`
    /// once the token is cancelled, or `ok`. `/lifted` takes its body before the seconds and has no
    /// deadline, `/kept` is the same with one. `/stream` gives 4 KiB at once and each time they are over.
    fn app(stopping: &CancellationToken) -> (Router, Waiting) {
        let waiting = Waiting::new(Semaphore::new(0));
        let (stopping, count) = (stopping.clone(), Arc::clone(&waiting));
        let limits = limits("http_max_request_body_size = 1024");
        let or_refusal =
            |body: Result<Bytes, Response>| body.map_or_else(|r| r, Bytes::into_response);
        let answer =
            async move |uri: Uri, Extension(no_deadline): Extension<NoDeadline>, body: Body| {
                let secs = uri.query().and_then(|q| q.parse().ok()).unwrap_or(0);
                // Read their body first, then work.
                if let "/lifted" | "/lifted-big" | "/kept" = uri.path() {
                    if uri.path() != "/kept" {
                        no_deadline.lift();
                    }
                    let body = to_bytes(body, 1024).await.unwrap();
                    sleep(Duration::from_secs(secs)).await;
                    return if uri.path() == "/lifted-big" {
                        vec![b'x'; 1 << 20].into_response()
                    } else {
                        body.into_response()
                    };
                }
                if uri.path() != "/stream" {
                    sleep(Duration::from_secs(secs)).await;
                }
                match uri.path() {
                    "/body" => or_refusal(bytes(&limits, body, Cap::General).await),
                    "/value" => or_refusal(bytes(&limits, body, Cap::Kv).await),
                    "/big" => vec![b'x'; 1 << 20].into_response(),
                    "/none" => StatusCode::NOT_FOUND.into_response(),
                    "/broken" => {
                        let sent = Full::new(Bytes::from("hello"));
                        let sent = sent.map_err(|e: Infallible| -> io::Error { match e {} });
                        let end = async {
                            sleep(S).await;
                            Some(Err(io::ErrorKind::UnexpectedEof.into()))
                        };
                        let sent = sent.with_trailers(end).into_data_stream();
                        Body::from_stream(sent).into_response()
                    }
                    "/work" => tokio::task::block_in_place(|| {
                        count.add_permits(1);
                        std::thread::sleep(9 * S);
                        "worked".into_response()
                    }),
                    "/stream" => endless(
                        Box::new(Every(interval(Duration::from_secs(secs.max(1))))),
                        Some(&no_deadline),
                        &stopping,
                    ),
                    "/header" => [("x-consul-knownleader", "true")].into_response(),
                    "/wait" => {
                        count.add_permits(1);
                        stopping.cancelled().await;
                        "stopped".into_response()
                    }
                    _ => format!("ok{secs}").into_response(),
                }
            };
        (Router::new().fallback(answer), waiting)
    }

    fn info() -> ConnInfo {
        let addr = |port| ([127, 0, 0, 1], port).into();
        ConnInfo::new(addr(40_000), addr(8500))
    }

    /// A served connection.
    pub(super) struct Conn {
        ended: JoinHandle<Instant>,
        stopping: CancellationToken,
    }

    impl Conn {
        fn new<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
            io: S,
            tls: Option<Arc<ServerConfig>>,
            handshake: Duration,
        ) -> Self {
            let stopping = CancellationToken::new();
            let (app, _) = app(&stopping);
            let served = serve_conn(io, tls, info(), app, handshake, stopping.clone());
            let ended = tokio::spawn(async {
                served.await;
                Instant::now()
            });
            Self { ended, stopping }
        }

        /// When it ends.
        pub(super) async fn ended(self) -> Instant {
            let ended = timeout(Duration::from_secs(2_000), self.ended).await;
            ended.expect("still served").unwrap()
        }
    }

    /// A connection without TLS; each direction holds 1 KiB.
    pub(super) fn connect() -> (DuplexStream, Conn) {
        let (client, server) = duplex(1024);
        (client, Conn::new(server, None, Duration::from_secs(5)))
    }

    pub(super) async fn connect_tls() -> (TlsStream<DuplexStream>, Conn) {
        let pki = Pki::new();
        let (client, server) = duplex(1024);
        let conn = Conn::new(server, Some(pki.server(false)), Duration::from_secs(5));
        (pki.connect(client, true, &[]).await, conn)
    }

    /// A CA, and one certificate of it for both ends.
    struct Pki {
        roots: Arc<RootCertStore>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    }

    impl Pki {
        fn new() -> Self {
            let ca_key = KeyPair::generate().unwrap();
            let mut ca = CertificateParams::default();
            ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            let ca_cert = ca.self_signed(&ca_key).unwrap();
            let key = KeyPair::generate().unwrap();
            let leaf = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
            let leaf = leaf.signed_by(&key, &Issuer::new(ca, ca_key)).unwrap();
            let mut roots = RootCertStore::empty();
            roots.add(ca_cert.der().clone()).unwrap();
            Self {
                roots: Arc::new(roots),
                chain: vec![leaf.der().clone()],
                key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
            }
        }

        /// As `unsu_config::https_tls` makes it.
        fn server(&self, verify_incoming: bool) -> Arc<ServerConfig> {
            let provider = Arc::new(aws_lc_rs::default_provider());
            let config = ServerConfig::builder_with_provider(Arc::clone(&provider))
                .with_safe_default_protocol_versions()
                .unwrap();
            let config = if verify_incoming {
                let roots = Arc::clone(&self.roots);
                let verifier = WebPkiClientVerifier::builder_with_provider(roots, provider);
                config.with_client_cert_verifier(verifier.build().unwrap())
            } else {
                config.with_no_client_auth()
            };
            let (chain, key) = (self.chain.clone(), self.key.clone_key());
            let mut config = config.with_single_cert(chain, key).unwrap();
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            Arc::new(config)
        }

        /// A client that shows its certificate or none, and offers `alpn`.
        async fn connect<S: AsyncRead + AsyncWrite + Unpin>(
            &self,
            io: S,
            certificate: bool,
            alpn: &[&[u8]],
        ) -> TlsStream<S> {
            let provider = Arc::new(aws_lc_rs::default_provider());
            let config = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(Arc::clone(&self.roots));
            let mut config = if certificate {
                let (chain, key) = (self.chain.clone(), self.key.clone_key());
                config.with_client_auth_cert(chain, key).unwrap()
            } else {
                config.with_no_client_auth()
            };
            config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
            let name = ServerName::try_from("localhost").unwrap();
            let connecting = TlsConnector::from(Arc::new(config)).connect(name, io);
            connecting.await.unwrap()
        }
    }

    pub(super) fn get(target: &str) -> Vec<u8> {
        format!("GET {target} HTTP/1.1\r\nHost: localhost\r\n\r\n").into_bytes()
    }

    /// The head of the next answer, as sent, and its body.
    pub(super) async fn read_answer<S: AsyncRead + Unpin>(io: &mut S) -> (String, Vec<u8>) {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(io.read_u8().await.unwrap());
        }
        let head = String::from_utf8(head).unwrap();
        let lines = head.lines().filter_map(|l| l.split_once(": "));
        let mut lengths = lines.filter(|(name, _)| name.eq_ignore_ascii_case("content-length"));
        let length = lengths.next().unwrap().1.parse().unwrap();
        let mut body = vec![0; length];
        io.read_exact(&mut body).await.unwrap();
        (head, body)
    }

    /// `end` is `secs` after `start`, within a tenth of a second.
    pub(super) fn assert_at(start: Instant, end: Instant, secs: u64) {
        let took = end - start;
        let want = Duration::from_secs(secs);
        let late = Duration::from_millis(100);
        assert!(took >= want && took < want + late, "{took:?}, not {want:?}");
    }

    const S: Duration = Duration::from_secs(1);

    /// Listeners on loopback, one for each of `tls`, with the app of [`app`].
    async fn start(
        per_client: u32,
        tls: &[Option<Arc<ServerConfig>>],
    ) -> (HttpServer, Vec<SocketAddr>, Waiting) {
        start_with_all(per_client, u64::MAX, tls).await
    }

    /// As [`start`], with a limit over all clients.
    async fn start_with_all(
        per_client: u32,
        all: u64,
        tls: &[Option<Arc<ServerConfig>>],
    ) -> (HttpServer, Vec<SocketAddr>, Waiting) {
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        for tls in tls {
            let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
            addrs.push(tcp.local_addr().unwrap());
            let tls = tls.clone().map(Live::from);
            listeners.push(Listener { tcp, tls });
        }
        let stopping = CancellationToken::new();
        let (app, waiting) = app(&stopping);
        let limits = ConnLimits {
            per_client: Arc::new(move || per_client),
            all,
            handshake: 5 * S,
        };
        let server = start_with(listeners, app, limits, stopping);
        (server, addrs, waiting)
    }

    /// Stops `server`, whose requests all end at once.
    async fn stop(server: HttpServer) {
        // Far less than the 5 s that a request may take; an idle machine needs some ms.
        let stopped = timeout(3 * S, server.shutdown()).await;
        stopped.expect("still running");
    }

    /// What `io` still reads until the server closes.
    async fn rest<S: AsyncRead + Unpin>(io: &mut S) -> Vec<u8> {
        let mut rest = Vec::new();
        let read = timeout(20 * S, io.read_to_end(&mut rest)).await;
        read.expect("still open").unwrap();
        rest
    }

    /// The answer to `GET target`.
    async fn ask<S: AsyncRead + AsyncWrite + Unpin>(io: &mut S, target: &str) -> (String, Vec<u8>) {
        io.write_all(&get(target)).await.unwrap();
        io.flush().await.unwrap();
        read_answer(io).await
    }

    // req: ARC-6, API-001
    #[tokio::test]
    async fn connection_201_of_one_ip_is_closed() {
        let pki = Pki::new();
        let (_server, addrs, _) = start(2, &[None, Some(pki.server(false))]).await;
        let (http, https) = (addrs[0], addrs[1]);
        let mut first = TcpStream::connect(http).await.unwrap();
        assert_eq!(ask(&mut first, "/").await.1, b"ok0");
        let second = TcpStream::connect(https).await.unwrap();
        let mut second = pki.connect(second, true, &[]).await;
        assert_eq!(ask(&mut second, "/").await.1, b"ok0");

        // http-api.md §9.8.
        let mut third = TcpStream::connect(http).await.unwrap();
        let want = "HTTP/1.1 429 Too Many Requests\r\nContent-Type: text/plain\r\nContent-Length: 81\r\nConnection: close\r\n\r\nYour IP is issuing too many concurrent connections, please rate limit your calls\n";
        assert_eq!(String::from_utf8(rest(&mut third).await).unwrap(), want);
        let mut third = TcpStream::connect(https).await.unwrap();
        assert_eq!(rest(&mut third).await, b"");
        assert_eq!(ask(&mut first, "/").await.1, b"ok0");
        assert_eq!(ask(&mut second, "/").await.1, b"ok0");

        drop(first);
        // The server needs a moment to see it.
        let served = async {
            loop {
                let mut next = TcpStream::connect(http).await.unwrap();
                let _ = next.write_all(&get("/")).await;
                let mut status = [0; 12];
                if next.read_exact(&mut status).await.is_ok() && status == *b"HTTP/1.1 200" {
                    return;
                }
                sleep(S / 100).await;
            }
        };
        timeout(20 * S, served).await.expect("no free slot");
    }

    // req: ARC-6, API-001
    #[tokio::test]
    async fn one_connection_more_than_all_may_have_is_refused() {
        let pki = Pki::new();
        // ruling: M5-Q39: with no limit for one client, too.
        let (_server, addrs, _) = start_with_all(0, 2, &[None, Some(pki.server(false))]).await;
        let mut open = Vec::new();
        for _ in 0..2 {
            let mut io = TcpStream::connect(addrs[0]).await.unwrap();
            assert_eq!(ask(&mut io, "/").await.1, b"ok0");
            open.push(io);
        }
        let mut third = TcpStream::connect(addrs[0]).await.unwrap();
        let (head, body) = read_answer(&mut third).await;
        assert!(
            head.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
            "{head}"
        );
        assert!(head.contains("\r\nConnection: close\r\n"), "{head}");
        assert!(body.starts_with(b"Too many open connections"));
        assert_eq!(rest(&mut third).await, b"");
        let mut third = TcpStream::connect(addrs[1]).await.unwrap();
        assert_eq!(rest(&mut third).await, b"");
        assert_eq!(ask(&mut open[0], "/").await.1, b"ok0");
    }

    // req: ARC-6
    #[tokio::test]
    async fn refusals_are_logged_once_a_minute() {
        // ruling: M5-Q39.
        for (per_client, all, why) in [
            (1, 9, "too many connections of one client"),
            (9, 1, "too many connections of all clients"),
        ] {
            let log = logged(async {
                // On both listeners.
                let pki = Pki::new();
                let tls = [None, Some(pki.server(false))];
                let (_server, addrs, _) = start_with_all(per_client, all, &tls).await;
                let mut first = TcpStream::connect(addrs[0]).await.unwrap();
                ask(&mut first, "/").await;
                for _ in 0..3 {
                    for addr in &addrs {
                        rest(&mut TcpStream::connect(addr).await.unwrap()).await;
                    }
                }
            })
            .await;
            let lines: Vec<_> = log.lines().filter(|l| l.contains("too many")).collect();
            assert_eq!(lines.len(), 1, "{log}");
            assert!(lines[0].contains(" WARN "), "{log}");
            assert!(lines[0].contains(why), "{log}");
            assert!(lines[0].contains("client=127.0.0.1:"), "{log}");
        }
    }

    // req: API-001
    #[tokio::test]
    async fn zero_is_no_connection_limit() {
        let (_server, addrs, _) = start(0, &[None]).await;
        let mut open = Vec::new();
        for _ in 0..5 {
            let mut io = TcpStream::connect(addrs[0]).await.unwrap();
            assert_eq!(ask(&mut io, "/").await.1, b"ok0");
            open.push(io);
        }
    }

    // req: API-001
    #[tokio::test]
    async fn accepted_connections_have_nodelay() {
        // On every address; the client asks for loopback.
        let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
        let addr = ("127.0.0.1", listener.local_addr().unwrap().port());
        let _client = TcpStream::connect(addr).await.unwrap();
        let (accepted, client) = listener.accept().await.unwrap();
        assert!(!accepted.nodelay().unwrap());
        let conn = prepare(&accepted, client).unwrap();
        assert!(accepted.nodelay().unwrap());
        assert_eq!(conn.client(), client);
        // ruling: M5-Q10: not the listener's.
        assert_eq!(
            conn.local(),
            addr.0
                .parse()
                .map(|ip: IpAddr| (ip, addr.1).into())
                .unwrap()
        );
    }

    // req: API-001, WIRE-006
    #[tokio::test]
    async fn https_serves_and_wants_certificates() {
        let pki = Pki::new();
        let (_server, addrs, _) = start(0, &[Some(pki.server(true))]).await;
        let connect = async |certificate, alpn| {
            let io = TcpStream::connect(addrs[0]).await.unwrap();
            pki.connect(io, certificate, alpn).await
        };
        let mut known = connect(true, &[b"h2", b"http/1.1"]).await;
        assert_eq!(known.get_ref().1.alpn_protocol(), Some(&b"http/1.1"[..]));
        assert_eq!(ask(&mut known, "/").await.1, b"ok0");
        // http-api.md §9.9: with TLS 1.3 the client learns it at its first read.
        let mut unknown = connect(false, &[]).await;
        let _ = unknown.write_all(&get("/")).await;
        let refused = unknown.read(&mut [0]).await.unwrap_err().to_string();
        assert!(refused.contains("CertificateRequired"), "{refused}");
    }

    // req: API-001
    #[tokio::test(start_paused = true)]
    async fn header_names_are_in_title_case() {
        let (mut client, _conn) = connect();
        let (head, _) = ask(&mut client, "/header").await;
        // http-api.md §9.5.
        assert!(
            head.contains("\r\nX-Consul-Knownleader: true\r\n"),
            "{head}"
        );
        assert!(head.contains("\r\nContent-Length: 0\r\n"), "{head}");
    }

    // req: ARC-6, WIRE-006
    #[tokio::test(start_paused = true)]
    async fn stalled_handshake_ends_at_its_limit() {
        let pki = Pki::new();
        for secs in [5, 2] {
            // The begin of a handshake record.
            for sent in [&b""[..], &[0x16, 0x03, 0x01]] {
                let start = Instant::now();
                let (mut client, server) = duplex(1024);
                let limit = Duration::from_secs(secs);
                let conn = Conn::new(server, Some(pki.server(false)), limit);
                client.write_all(sent).await.unwrap();
                // ruling: M5-Q12.
                assert_at(start, conn.ended().await, secs);
            }
        }
    }

    // req: API-006, ARC-6
    #[tokio::test]
    async fn blocked_reads_do_not_hold_up_the_stop() {
        let (server, addrs, waiting) = start(0, &[None]).await;
        let open = async || TcpStream::connect(addrs[0]).await.unwrap();
        let mut blocked = [open().await, open().await, open().await];
        for io in &mut blocked {
            io.write_all(&get("/wait")).await.unwrap();
        }
        let mut idle = open().await;
        ask(&mut idle, "/").await;
        let mut silent = open().await;
        let _all = timeout(20 * S, waiting.acquire_many(3))
            .await
            .unwrap()
            .unwrap();

        stop(server).await;
        // Every task has ended: the app of each held a clone.
        assert_eq!(Arc::strong_count(&waiting), 1);
        for io in &mut blocked {
            let (head, body) = read_answer(io).await;
            assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
            assert_eq!(body, b"stopped");
            assert_eq!(rest(io).await, b"");
        }
        assert_eq!(rest(&mut idle).await, b"");
        assert_eq!(rest(&mut silent).await, b"");
        assert!(TcpStream::connect(addrs[0]).await.is_err());
    }

    // req: API-006, ARC-6
    #[tokio::test(start_paused = true)]
    async fn running_request_gets_5_s() {
        // ruling: M5-Q15. What the client has sent 1 s before the stop, how long after it the
        // connection ends, and what the client reads.
        for (sent, secs, want) in [
            (get("/wait"), 0, "stopped"),
            (get("/?2"), 1, "ok2"),
            (get("/?10"), 5, ""),
            (Vec::new(), 0, ""),
            // hyper does not count half a header as idle.
            (b"GET / HT".to_vec(), 5, ""),
        ] {
            let (mut client, conn) = connect();
            client.write_all(&sent).await.unwrap();
            sleep(S).await;
            conn.stopping.cancel();
            assert_at(Instant::now(), conn.ended().await, secs);
            let read = String::from_utf8(rest(&mut client).await).unwrap();
            assert!(read.ends_with(want), "{read}");
            assert_eq!(read.is_empty(), want.is_empty(), "{read}");
        }
        // An idle one, and one in its handshake.
        let (mut client, conn) = connect();
        ask(&mut client, "/").await;
        sleep(S).await;
        conn.stopping.cancel();
        assert_at(Instant::now(), conn.ended().await, 0);
        let (_client, server) = duplex(1024);
        let conn = Conn::new(server, Some(Pki::new().server(false)), 5 * S);
        sleep(S).await;
        conn.stopping.cancel();
        assert_at(Instant::now(), conn.ended().await, 0);
    }

    /// What is logged while `run` runs, from TRACE up.
    async fn logged(run: impl Future<Output = ()>) -> String {
        let file = Arc::new(tempfile::tempfile().unwrap());
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(Arc::clone(&file))
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        run.await;
        drop(guard);
        let (mut log, mut file) = (String::new(), &*file);
        file.rewind().unwrap();
        file.read_to_string(&mut log).unwrap();
        log
    }

    // req: API-001, ARC-6
    #[tokio::test(flavor = "multi_thread")]
    async fn work_that_does_not_yield_holds_up_the_stop_for_6_s_at_most() {
        let (server, addrs, waiting) = start(0, &[None]).await;
        let mut io = TcpStream::connect(addrs[0]).await.unwrap();
        io.write_all(&get("/work")).await.unwrap();
        let _at_work = timeout(20 * S, waiting.acquire()).await.unwrap().unwrap();
        let begin = Instant::now();
        server.shutdown().await;
        let took = begin.elapsed();
        assert!(took >= 5 * S && took < 7 * S, "{took:?}");
    }

    // req: SEC-004
    #[tokio::test]
    async fn no_token_reaches_the_listeners_log() {
        let log = logged(async {
            let (server, addrs, _) = start(0, &[None, Some(Pki::new().server(false))]).await;
            for request in [
                "GET /?token=seekrit-1&filter=seekrit-2 HTTP/1.1\r\nHost: localhost\r\n\r\n",
                "GET / HTTP/1.1\r\nHost: localhost\r\nX-Consul-Token: seekrit-3\r\n\r\n",
                "GET / HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer seekrit-4\r\n\r\n",
                "GET /?token=seekrit-5 HTTP/9\r\nX-Consul-Token: seekrit-6\r\n\r\n",
                "GET / HTTP/1.1\r\nX-Consul-Token: seekrit-7\r\nseekrit-8\r\n\r\n",
            ] {
                let mut io = TcpStream::connect(addrs[0]).await.unwrap();
                io.write_all(request.as_bytes()).await.unwrap();
                read_answer(&mut io).await;
            }
            // Plain HTTP to the HTTPS port.
            let mut io = TcpStream::connect(addrs[1]).await.unwrap();
            let request = "GET /?token=seekrit-9 HTTP/1.1\r\n\r\n";
            io.write_all(request.as_bytes()).await.unwrap();
            // TLS's alert.
            rest(&mut io).await;
            stop(server).await;
        })
        .await;
        // The malformed ones.
        assert!(log.matches("connection closed").count() >= 2, "{log}");
        assert!(log.contains("TLS handshake failed"), "{log}");
        assert!(!log.contains("seekrit"), "{log}");
    }

    // req: ARC-6
    #[tokio::test(start_paused = true)]
    async fn a_failing_accept_is_tried_again_and_logged_once_a_minute() {
        // A socket that is no listener, at its end: accept is an error at once.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (tcp, _) = listener.accept().unwrap();
        peer.write_all(b"x").unwrap();
        tcp.set_nonblocking(true).unwrap();
        let tcp = TcpListener::from_std(OwnedFd::from(tcp).into()).unwrap();
        let log = logged(async {
            let limits = ConnLimits {
                per_client: Arc::new(|| 0),
                all: u64::MAX,
                handshake: S,
            };
            let stopping = CancellationToken::new();
            let (app, _) = app(&stopping);
            let listeners = vec![Listener { tcp, tls: None }];
            let server = start_with(listeners, app, limits, stopping);
            // At 0, 0.1, 0.3, 0.7, 1.5 and then every second: 63 times before 60.5 s.
            sleep(100 * S).await;
            let start = Instant::now();
            stop(server).await;
            assert_at(start, Instant::now(), 0);
        })
        .await;
        let lines: Vec<_> = log
            .lines()
            .filter(|l| l.contains("cannot accept"))
            .collect();
        assert_eq!(lines.len(), 2, "{log}");
        assert!(lines.iter().all(|l| l.contains(" WARN ")), "{log}");
        assert!(lines[0].contains("left_out=0 "), "{log}");
        assert!(lines[1].contains("left_out=62 "), "{log}");
    }

    /// The first line of the answer to what is sent in `pieces`, 1 s after each other, on a
    /// connection that has answered already.
    async fn status(pieces: &[&[u8]]) -> String {
        let (mut client, _conn) = connect();
        assert_eq!(ask(&mut client, "/").await.1, b"ok0");
        for piece in pieces {
            client.write_all(piece).await.unwrap();
            sleep(S).await;
        }
        let head = read_answer(&mut client).await.0;
        head.lines().next().unwrap().to_owned()
    }

    // req: API-003, KV-001
    #[tokio::test(start_paused = true)]
    async fn a_raw_number_sign_in_the_target_is_refused() {
        // ruling: M5-Q16.
        let want = "HTTP/1.1 400 Bad Request: a # in the URL must be sent as %23";
        for target in [
            "/v1/kv/a#b",
            "/#",
            "/?a=b#c",
            "/a#b#c",
            "HTTP://localhost/a#b",
            "http://localhost#a",
        ] {
            let request = format!("PUT {target} HTTP/1.1\r\nHost: localhost\r\n\r\n");
            let request = request.as_bytes();
            assert_eq!(status(&[request]).await, want, "{target}");
            let bytes: Vec<_> = request.chunks(12).collect();
            assert_eq!(status(&bytes).await, want, "{target}");
            // Empty lines before a request count for nothing.
            assert_eq!(status(&[b"\r\n\n", request]).await, want, "{target}");
            // The first of a connection, which then closes.
            let (mut client, _conn) = connect();
            client.write_all(request).await.unwrap();
            let read = String::from_utf8(rest(&mut client).await).unwrap();
            assert!(read.starts_with(want), "{read}");
            assert!(read.contains("\r\nConnection: close\r\n"), "{read}");
            assert!(read.ends_with(&want["HTTP/1.1 ".len()..]), "{read}");
        }
        for pieces in [
            &["GET /a%23b HTTP/1.1\r\nHost: localhost\r\n\r\n"][..],
            &["GET / HTTP/1.1\r\nHost: localhost\r\nX: /#\r\n\r\n"],
            &[
                "GET / HTTP/1.1\r\nHost: localhost\r\nReferer: ",
                "/#\r\n\r\n",
            ],
            &["PUT / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\n\r\n/#\n"],
        ] {
            let pieces: Vec<_> = pieces.iter().map(|p| p.as_bytes()).collect();
            assert_eq!(status(&pieces).await, "HTTP/1.1 200 OK", "{pieces:?}");
        }
    }

    // req: API-003, KV-001
    #[tokio::test(start_paused = true)]
    async fn a_number_sign_in_a_body_is_nothing() {
        let (mut client, _conn) = connect();
        for _ in 0..3 {
            let request = b"PUT /body HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\n\r\n";
            client.write_all(request).await.unwrap();
            sleep(S).await;
            client.write_all(b"/#\n").await.unwrap();
            let (head, body) = read_answer(&mut client).await;
            assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
            assert_eq!(body, b"/#\n");
        }
        // The one after a body is still seen.
        client
            .write_all(b"PUT /body#1 HTTP/1.1\r\nHost: a\r\n\r\n")
            .await
            .unwrap();
        assert!(
            read_answer(&mut client)
                .await
                .0
                .starts_with("HTTP/1.1 400 ")
        );
    }

    /// A `PUT` to `target` whose body ends in `end`. For `/body` it is a KiB less some bytes, so
    /// that this arrives with a read of its own; another route answers without a read, so there it
    /// arrives with the header.
    pub(super) fn put(target: &str, end: &str) -> Vec<u8> {
        let length = if target.starts_with("/body") {
            1000
        } else {
            100
        };
        let head = format!("HTTP/1.1\r\nHost: localhost\r\nContent-Length: {length}\r\n\r\n");
        format!("PUT {target} {head}{end:x>length$}").into_bytes()
    }

    // req: API-003, ARC-6
    #[tokio::test(start_paused = true)]
    async fn an_answer_to_an_unread_body_closes() {
        for target in ["/none", "/none?1", "/big"] {
            let request = put(target, "");
            let body = request.len() - 100;
            // http-api.md §9.18; ruling: M5-Q49.
            let (mut client, _conn) = connect();
            client.write_all(&request[..body + 10]).await.unwrap();
            let (head, _) = read_answer(&mut client).await;
            assert!(head.contains("\r\nConnection: close\r\n"), "{head}");
            assert_eq!(rest(&mut client).await, b"");

            let (mut client, _conn) = connect();
            client.write_all(&request).await.unwrap();
            let (head, _) = read_answer(&mut client).await;
            assert!(!head.contains("Connection:"), "{head}");
            assert_eq!(ask(&mut client, "/").await.1, b"ok0");
        }
    }

    /// Writes the whole of a large body before it looks at the answer, which begins with `want`.
    async fn put_all<S: AsyncRead + AsyncWrite + Unpin>(mut io: S, target: &str, want: &str) {
        let length = 3 << 20;
        let head =
            format!("PUT {target} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {length}\r\n\r\n");
        let request = [head.into_bytes(), vec![b'x'; length]].concat();
        io.write_all(&request).await.unwrap();
        io.flush().await.unwrap();
        let read = String::from_utf8(rest(&mut io).await).unwrap();
        assert!(read.starts_with(want), "{read}");
    }

    // req: API-003, ARC-6
    #[tokio::test]
    async fn an_early_answer_reaches_a_client_that_still_writes() {
        // RFC 9112 §9.6. The rounds are for the old way, which lost only some of the answers.
        let pki = Pki::new();
        let (_server, addrs, _) = start(0, &[None, Some(pki.server(false))]).await;
        for _ in 0..20 {
            for (target, want) in [("/body", "HTTP/1.1 413 "), ("/none", "HTTP/1.1 404 ")] {
                let io = TcpStream::connect(addrs[0]).await.unwrap();
                put_all(io, target, want).await;
                let io = TcpStream::connect(addrs[1]).await.unwrap();
                put_all(pki.connect(io, true, &[]).await, target, want).await;
            }
        }
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn the_rest_of_a_refused_body_is_read_for_1_s() {
        let owes = put_body("Content-Length: 1000000000");
        // What is sent at once, and how long after its answer the connection ends, while the
        // client sends a byte now and then, or nothing.
        for (sent, secs) in [
            (owes, 1),
            // hyper's own refusal.
            (b"GET / HTTP/1.1\r\nno header\r\n\r\n".to_vec(), 1),
            // Nothing is owed.
            (put_body("Content-Length: 0\r\nConnection: close"), 0),
            // No answer.
            (b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec(), 0),
        ] {
            for sends in [false, true] {
                let (mut client, conn) = connect();
                let start = Instant::now();
                client.write_all(&sent).await.unwrap();
                // The write side ends at once.
                let read = rest(&mut client).await;
                assert_eq!(read.is_empty(), sent.starts_with(b"PRI"));
                assert_at(start, Instant::now(), 0);
                let steps = async {
                    loop {
                        sleep(S / 10).await;
                        if sends {
                            let _ = client.write_all(b"x").await;
                        }
                    }
                };
                let end = tokio::select! { end = conn.ended() => end, () = steps => return };
                assert_at(start, end, secs);
            }
        }
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn a_client_that_never_stops_sending_is_cut_after_64_mib() {
        let (mut client, conn) = connect();
        let start = Instant::now();
        client
            .write_all(&put_body("Content-Length: 1000000000"))
            .await
            .unwrap();
        let mut sent = 0;
        while let Ok(n) = client.write(&[b'x'; 1024]).await {
            sent += n;
        }
        let over = sent - (64 << 20);
        // What hyper had read and what was on its way.
        assert!(over <= 2048, "{over}");
        assert_at(start, conn.ended().await, 0);
    }

    // req: API-006, ARC-6
    #[tokio::test(start_paused = true)]
    async fn the_stop_does_not_wait_for_a_refused_body() {
        // Stopped after the answer, or before it.
        for target in ["/none", "/wait"] {
            let (mut client, conn) = connect();
            let request = put(target, "");
            client
                .write_all(&request[..request.len() - 1])
                .await
                .unwrap();
            sleep(S / 2).await;
            conn.stopping.cancel();
            assert_at(Instant::now(), conn.ended().await, 0);
            assert!(rest(&mut client).await.starts_with(b"HTTP/1.1 "));
        }
    }

    // req: API-003, ARC-6
    #[tokio::test(start_paused = true)]
    async fn two_lengths_never_make_two_requests() {
        let (length, chunked) = ("Content-Length: 4\r\n", "Transfer-Encoding: chunked\r\n");
        for headers in [[length, chunked], [chunked, length]] {
            let (mut client, _conn) = connect();
            let request = format!(
                "PUT /body HTTP/1.1\r\nHost: localhost\r\n{}\r\n3\r\nabc\r\n0\r\n\r\n",
                headers.concat()
            );
            let all = [request.as_bytes(), &get("/")].concat();
            client.write_all(&all).await.unwrap();
            let read = String::from_utf8(rest(&mut client).await).unwrap();
            // http-api.md §9.23: the chunks count.
            assert!(read.starts_with("HTTP/1.1 200 OK\r\n"), "{read}");
            assert!(read.contains("\r\nConnection: close\r\n"), "{read}");
            assert!(read.ends_with("\r\n\r\nabc"), "{read}");
            assert_eq!(read.matches("HTTP/1.1 ").count(), 1, "{read}");
        }
    }

    /// The header of a `PUT` to `/body` with this line in it.
    pub(super) fn put_body(line: &str) -> Vec<u8> {
        format!("PUT /body HTTP/1.1\r\nHost: localhost\r\n{line}\r\n\r\n").into_bytes()
    }

    // req: API-003, ARC-6
    #[tokio::test(start_paused = true)]
    async fn a_half_closed_client_gets_its_error() {
        // http-api.md §9.23; the chunk size that is none needs no end.
        for (line, sent, closes) in [
            ("Content-Length: 10", "hello", true),
            ("Transfer-Encoding: chunked", "5\r\nhello\r\n", true),
            ("Transfer-Encoding: chunked", "5\r\nhello\r\nzz\r\n", false),
        ] {
            let (mut client, conn) = connect();
            client.write_all(&put_body(line)).await.unwrap();
            client.write_all(sent.as_bytes()).await.unwrap();
            if closes {
                client.shutdown().await.unwrap();
            }
            let start = Instant::now();
            let (head, body) = read_answer(&mut client).await;
            assert!(head.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{head}");
            assert_eq!(body, b"Request decode failed: unexpected EOF");
            assert_eq!(rest(&mut client).await, b"");
            // Else the server reads on for 1 s.
            assert_at(start, conn.ended().await, u64::from(!closes));
        }
    }

    // req: API-003
    #[tokio::test(start_paused = true)]
    async fn a_client_that_expects_continue_gets_it() {
        let expect =
            |length: u64| put_body(&format!("Content-Length: {length}\r\nExpect: 100-continue"));
        let (mut client, _conn) = connect();
        client.write_all(&expect(5)).await.unwrap();
        // http-api.md §9.14.
        let mut go_on = [0; 25];
        client.read_exact(&mut go_on).await.unwrap();
        assert_eq!(&go_on, b"HTTP/1.1 100 Continue\r\n\r\n");
        client.write_all(b"hello").await.unwrap();
        let (head, body) = read_answer(&mut client).await;
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert_eq!(body, b"hello");
        assert_eq!(ask(&mut client, "/").await.1, b"ok0");

        let (mut client, _conn) = connect();
        client.write_all(&expect(1025)).await.unwrap();
        let (head, _) = read_answer(&mut client).await;
        let want = "HTTP/1.1 413 Request Entity Too Large\r\n";
        assert!(head.starts_with(want), "{head}");
        assert_eq!(rest(&mut client).await, b"");
    }

    // req: API-003, KV-001
    #[tokio::test(start_paused = true)]
    async fn a_request_behind_a_body_is_seen_as_it_is() {
        let ok = "HTTP/1.1 200 OK";
        let refused = "HTTP/1.1 400 Bad Request: a # in the URL must be sent as %23";
        for (end, next, want) in [
            ("http://a.example/#/", "/", ok),
            ("GET /#a HTTP/1.1\r\n\r\n", "/", ok),
            ("a\n", "/k#1", refused),
            ("GET /k HTTP/1.1\n", "/k#1", refused),
        ] {
            // One route reads the body, the other does not.
            for (target, is_piped) in [
                ("/body", false),
                ("/none?1", false),
                ("/body", true),
                ("/none?1", true),
            ] {
                let (mut client, _conn) = connect();
                let (mut first, next) = (put(target, end), get(next));
                if is_piped {
                    first.extend(&next);
                }
                client.write_all(&first).await.unwrap();
                read_answer(&mut client).await;
                if !is_piped {
                    client.write_all(&next).await.unwrap();
                }
                let head = read_answer(&mut client).await.0;
                assert_eq!(head.lines().next(), Some(want), "{end} {target} {is_piped}");
            }
        }
    }

    // req: API-003, KV-001
    #[tokio::test(start_paused = true)]
    async fn a_piped_request_is_seen_as_it_is() {
        let ok = "HTTP/1.1 200 OK";
        let refused = "HTTP/1.1 400 Bad Request: a # in the URL must be sent as %23";
        let referer = b"GET / HTTP/1.1\r\nHost: localhost\r\nReferer: http://a.example/#/\r\n\r\n";
        for (piped, want) in [(&get("/k#1")[..], refused), (referer, ok)] {
            // Where the two requests are cut into two writes.
            let first = get("/?1");
            let all = [&first, piped].concat();
            for at in first.len()..=all.len() {
                let (mut client, _conn) = connect();
                client.write_all(&all[..at]).await.unwrap();
                sleep(S / 2).await;
                client.write_all(&all[at..]).await.unwrap();
                assert_eq!(read_answer(&mut client).await.1, b"ok1");
                let head = read_answer(&mut client).await.0;
                assert_eq!(head.lines().next(), Some(want), "{at}");
            }
        }
    }

    // req: API-003, ARC-6
    #[tokio::test(start_paused = true)]
    async fn an_answer_to_a_chunked_request_is_the_last() {
        let (mut client, _conn) = connect();
        let request = b"PUT /body HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n3\r\n/#\n\r\n0\r\n\r\n";
        client.write_all(request).await.unwrap();
        client.write_all(&get("/k#1")).await.unwrap();
        let read = String::from_utf8(rest(&mut client).await).unwrap();
        assert!(read.starts_with("HTTP/1.1 200 OK\r\n"), "{read}");
        assert!(read.contains("\r\nConnection: close\r\n"), "{read}");
        assert!(read.ends_with("\r\n\r\n/#\n"), "{read}");
    }

    /// A `PUT` of `hello`, with a `Content-Length` or in chunks.
    fn hello(target: &str, chunked: bool) -> Vec<u8> {
        let body = if chunked {
            "Transfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n"
        } else {
            "Content-Length: 5\r\n\r\nhello"
        };
        format!("PUT {target} HTTP/1.1\r\nHost: localhost\r\n{body}").into_bytes()
    }

    // req: ARC-6, API-001, SNAP-001
    #[tokio::test(start_paused = true)]
    async fn a_lifted_request_may_work_for_hours() {
        // ruling: M5-Q79
        for chunked in [false, true] {
            let (mut client, _conn) = connect();
            let start = Instant::now();
            let request = hello("/lifted?20000", chunked);
            client.write_all(&request).await.unwrap();
            let (head, body) = read_answer(&mut client).await;
            assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
            assert_eq!(body, b"hello");
            assert_at(start, Instant::now(), 20_000);
        }
        // Without it; with a `Content-Length` only the writes have the deadline.
        let (mut client, conn) = connect();
        let start = Instant::now();
        client.write_all(&hello("/kept?2000", true)).await.unwrap();
        assert_at(start, conn.ended().await, 900);
        assert_eq!(rest(&mut client).await, b"");
    }

    // req: ARC-6, API-001, SNAP-001
    #[tokio::test(start_paused = true)]
    async fn a_lifted_body_may_take_long() {
        // ruling: M5-Q79
        for (line, piece, end) in [
            ("Content-Length: 34", &b"x"[..], &b""[..]),
            ("Transfer-Encoding: chunked", b"1\r\nx\r\n", b"0\r\n\r\n"),
        ] {
            let (mut client, _conn) = connect();
            let head = String::from_utf8(put_body(line)).unwrap();
            let head = head.replace("/body", "/lifted");
            client.write_all(head.as_bytes()).await.unwrap();
            for _ in 0..34 {
                sleep(30 * S).await;
                client.write_all(piece).await.unwrap();
            }
            client.write_all(end).await.unwrap();
            let (head, body) = read_answer(&mut client).await;
            assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
            assert_eq!(body, [b'x'; 34]);
        }
    }

    // req: ARC-6, API-001, SNAP-001
    #[tokio::test(start_paused = true)]
    async fn the_answer_has_900_s_again() {
        // rulings: M5-Q12, Q79
        for chunked in [false, true] {
            let (mut client, conn) = connect();
            let request = hello("/lifted-big?1000", chunked);
            client.write_all(&request).await.unwrap();
            sleep(1_000 * S).await;
            assert_at(Instant::now(), conn.ended().await, 900);
        }
        // Nor does the next request on the connection go without.
        let (mut client, conn) = connect();
        let request = hello("/lifted?1000", false);
        client.write_all(&request).await.unwrap();
        assert_eq!(read_answer(&mut client).await.1, b"hello");
        sleep(60 * S).await;
        let start = Instant::now();
        client.write_all(&hello("/kept?2000", true)).await.unwrap();
        assert_at(start, conn.ended().await, 900);
    }

    // req: ARC-6, API-001, SNAP-001
    #[tokio::test(start_paused = true)]
    async fn a_go_on_that_waits_sets_no_deadline() {
        let (mut client, _conn) = connect();
        client.write_all(&put("/body", "")).await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(client.read_u8().await.unwrap());
        }
        // The body, which stays in the stream, leaves room for 24 bytes; the go-on has 25.
        let request = put_body("Transfer-Encoding: chunked\r\nExpect: 100-continue");
        let request = String::from_utf8(request).unwrap();
        let request = request.replace("/body", "/lifted?2000");
        client.write_all(request.as_bytes()).await.unwrap();
        sleep(100 * S).await;
        let mut read = [0; 1000 + 25];
        client.read_exact(&mut read).await.unwrap();
        assert!(read.ends_with(b"HTTP/1.1 100 Continue\r\n\r\n"));
        client.write_all(b"5\r\nhello\r\n0\r\n\r\n").await.unwrap();
        assert_eq!(read_answer(&mut client).await.1, b"hello");
    }

    // req: API-003, ARC-6, SNAP-001
    #[tokio::test(start_paused = true)]
    async fn a_body_that_fails_has_no_last_chunk() {
        // ruling: M5-Q77
        let (mut client, _conn) = connect();
        client.write_all(&get("/broken")).await.unwrap();
        let read = String::from_utf8(rest(&mut client).await).unwrap();
        assert!(
            read.contains("\r\nTransfer-Encoding: chunked\r\n"),
            "{read}"
        );
        assert!(read.ends_with("\r\n\r\n5\r\nhello\r\n"), "{read}");
    }

    // req: ARC-6, API-003
    #[tokio::test]
    async fn stalled_bodies_leave_room_for_small_ones() {
        // ruling: M5-Q60
        let (_server, addrs, _) = start(0, &[None]).await;
        let send = async |length: usize, sent: usize| {
            let mut io = TcpStream::connect(addrs[0]).await.unwrap();
            let head = format!(
                "PUT /value HTTP/1.1\r\nHost: localhost\r\nContent-Length: {length}\r\n\r\n"
            );
            io.write_all(head.as_bytes()).await.unwrap();
            io.write_all(&vec![b'x'; sent]).await.unwrap();
            io
        };
        let until_free = async |kib| {
            let free = async {
                while body_room() != kib {
                    sleep(S / 100).await;
                }
            };
            let free = timeout(20 * S, free).await;
            free.unwrap_or_else(|_| panic!("{} KiB are free, not {kib}", body_room()));
        };
        // All but 1 MiB, which two bodies fill.
        let others = Charge::body(255 << 20).unwrap_or_else(|_| panic!());
        let max = 512 << 10;
        let stalled = [send(max, max - 1).await, send(max, max - 1).await];
        until_free(0).await;

        // What shows that it is a large one is the last that is sent, so nothing is left unread.
        let mut large = send(max, (64 << 10) + 1).await;
        let (head, body) = read_answer(&mut large).await;
        assert!(
            head.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
            "{head}"
        );
        assert!(head.contains("\r\nConnection: close\r\n"), "{head}");
        assert!(body.starts_with(b"unsu: other large request bodies"));
        assert_eq!(rest(&mut large).await, b"");
        let mut small = send(64 << 10, 64 << 10).await;
        let (head, body) = read_answer(&mut small).await;
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert_eq!(body.len(), 64 << 10);

        drop(stalled);
        until_free(1 << 10).await;
        let mut large = send(max, max).await;
        assert_eq!(read_answer(&mut large).await.1.len(), max);
        until_free(1 << 10).await;
        drop(others);
        until_free(256 << 10).await;
    }

    // req: ARC-6, WIRE-006
    #[tokio::test(start_paused = true)]
    async fn a_timeout_ends_the_connection_in_order() {
        let log = logged(async {
            let (mut client, _conn) = connect_tls().await;
            ask(&mut client, "/").await;
            let start = Instant::now();
            // TLS's own end; without it this is an error.
            assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
            assert_at(start, Instant::now(), 120);
            for sent in ["", "GET /"] {
                let (mut client, _conn) = connect();
                client.write_all(sent.as_bytes()).await.unwrap();
                assert_eq!(rest(&mut client).await, b"");
            }
        })
        .await;
        assert!(!log.contains("writing"), "{log}");
    }

    // req: API-003, ARC-6
    #[tokio::test(start_paused = true)]
    async fn only_chunked_is_a_transfer_encoding() {
        let ask = async |values: &[&str]| {
            let lines = values.iter().map(|v| format!("Transfer-Encoding:{v}"));
            let line = lines.collect::<Vec<_>>().join("\r\n");
            let (mut client, _conn) = connect();
            let all = [&put_body(&line)[..], b"3\r\nabc\r\n0\r\n\r\n", &get("/")].concat();
            client.write_all(&all).await.unwrap();
            String::from_utf8(rest(&mut client).await).unwrap()
        };
        // http-api.md §9.23 for the first; the others as that one.
        for values in [
            &["chunked, chunked"][..],
            &["gzip, chunked"],
            &["identity, chunked"],
            &["chunked", "chunked"],
            &["identity", "chunked"],
            &["", "chunked"],
        ] {
            let read = ask(values).await;
            assert!(
                read.starts_with("HTTP/1.1 501 Not Implemented\r\n"),
                "{values:?}: {read}"
            );
            assert!(read.contains("\r\nConnection: close\r\n"), "{read}");
            let kind = "\r\nContent-Type: text/plain; charset=utf-8\r\n";
            assert!(read.contains(kind), "{read}");
            // And no answer of a handler.
            let end = "\r\n\r\nUnsupported transfer encoding";
            assert!(read.ends_with(end), "{read}");
        }
        for value in [" chunked", "Chunked", " \tCHUNKED \t"] {
            let read = ask(&[value]).await;
            assert!(read.starts_with("HTTP/1.1 200 OK\r\n"), "{read}");
            assert!(read.ends_with("\r\n\r\nabc"), "{read}");
        }
    }

    // req: ARC-6, API-003
    #[tokio::test(start_paused = true)]
    async fn what_hyper_refuses_itself() {
        let ask = async |request: &[u8]| {
            let (mut client, _conn) = connect();
            // The server may close before it has all.
            let _ = client.write_all(request).await;
            read_answer(&mut client).await
        };
        let get = |target: &str| format!("GET {target} HTTP/1.1\r\n\r\n").into_bytes();
        let lines = |n: usize| ["GET / HTTP/1.1\r\n", &"X: y\r\n".repeat(n), "\r\n"].concat();
        let long = |n: usize| format!("/{}", "a".repeat(n - 1));

        // The module's docs list these.
        let bad = "400 Bad Request";
        for (request, want) in [
            (lines(101).into(), "431 Request Header Fields Too Large"),
            (get("/v1/kv/a<b"), bad),
            (get("/v1/kv/a>b"), bad),
            (get("/v1/kv/a`b"), bad),
            (get("/v1/kv/a b"), bad),
            (get("/v1/kv/a\x01"), bad),
            (b"GET /v1/kv/\xff HTTP/1.1\r\n\r\n".into(), bad),
            (b"GET / HTTP/3.0\r\n\r\n".into(), bad),
            (b"GET /\r\n\r\n".into(), bad),
            (b"GET / HTTP/1.1\r\nno colon\r\n\r\n".into(), bad),
            (put_body("Transfer-Encoding: gzip"), bad),
            (put_body("Transfer-Encoding: identity"), bad),
            (put_body("Content-Length: 5\r\nContent-Length: 6"), bad),
            (put_body("Content-Length: 5, 5"), bad),
            (put_body("Content-Length: +5"), bad),
            (put_body("Content-Length: -5"), bad),
            (
                put_body("Content-Length: 18446744073709551615"),
                "431 Request Header Fields Too Large",
            ),
        ] {
            let (head, _) = ask(&request).await;
            let (status, headers) = head.split_once("\r\n").unwrap();
            assert_eq!(status, format!("HTTP/1.1 {want}"));
            let (headers, _) = headers.split_once("Date: ").unwrap();
            assert_eq!(headers, "Connection: close\r\nContent-Length: 0\r\n");
        }
        for request in [
            get(&long(65_000)),
            lines(100).into(),
            get("/v1/kv/a\"{}^|\\"),
            // Unlike other bytes above 0x7f.
            get("/v1/kv/\u{e9}"),
        ] {
            assert_eq!(ask(&request).await.1, b"ok0");
        }

        // http-api.md §9.9 has a 400 here.
        let (mut client, _conn) = connect();
        let preface = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
        client.write_all(preface).await.unwrap();
        assert_eq!(rest(&mut client).await, b"");
    }

    // req: ARC-6, API-003
    #[tokio::test]
    async fn headers_have_at_most_64_kib() {
        // ruling: M5-Q75.
        async fn status<C: AsyncRead + AsyncWrite + Unpin>(
            (mut client, _conn): (C, Conn),
            sent: &str,
        ) -> String {
            // The server may close before it has all.
            let _ = client.write_all(sent.as_bytes()).await;
            let _ = client.flush().await;
            read_answer(&mut client).await.0[9..12].to_owned()
        }
        let headers = |len: usize| {
            let line = "GET / HTTP/1.1\r\n";
            let end = "\r\n\r\n";
            let value = "a".repeat(len - line.len() - "X: ".len() - end.len());
            format!("{line}X: {value}{end}")
        };
        let not_ended = headers(65_537);
        for (sent, want) in [
            (&headers(65_536)[..], "200"),
            (&headers(65_537), "431"),
            (&headers(100_000), "431"),
            (&not_ended[..65_536], "431"),
        ] {
            let len = sent.len();
            // A little at a time, and all at once.
            assert_eq!(status(connect(), sent).await, want, "{len}");
            let (client, server) = duplex(1 << 20);
            let at_once = (client, Conn::new(server, None, 5 * S));
            assert_eq!(status(at_once, sent).await, want, "{len} at once");
            assert_eq!(status(connect_tls().await, sent).await, want, "{len}, TLS");
        }
    }

    // req: ARC-6, API-001
    #[tokio::test(start_paused = true)]
    async fn little_is_read_behind_a_request_at_work() {
        // ruling: M5-Q75.
        let (mut client, server) = duplex(1 << 20);
        let _conn = Conn::new(server, None, 5 * S);
        // hyper reads more at once after a large body.
        let value = vec![b'v'; 512 << 10];
        let line = format!("Content-Length: {}", value.len());
        let put = String::from_utf8(put_body(&line)).unwrap();
        let put = put.replacen("/body", "/value", 1);
        client.write_all(put.as_bytes()).await.unwrap();
        client.write_all(&value).await.unwrap();
        assert_eq!(read_answer(&mut client).await.1.len(), value.len());

        let mut sent = get("/wait");
        sent.resize(1 << 20, b'x');
        client.write_all(&sent).await.unwrap();
        sleep(S).await;
        // The room is what the server has read.
        let read = client.write(&sent).await.unwrap();
        assert!(read <= 128 << 10, "{read}");
    }

    // req: ARC-6, API-001
    #[test]
    fn many_open_files_do_not_make_more_connections() {
        // rulings: M5-Q39, M5-Q75.
        for (files, conns) in [
            (1024, 512),
            (16_382, 8191),
            (16_384, 8192),
            (16_386, 8192),
            (u64::MAX, 8192),
        ] {
            assert_eq!(all_conns(files), conns);
        }
    }
}
