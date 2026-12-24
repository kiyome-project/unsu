//! Test harness: a turmoil listener on `dispatch_table()`, a yamux client, a Raft node over
//! `KvConfig` and a test PKI generated at run time (no key material is committed).

#![allow(dead_code)] // each test crate uses a different part

use std::future::poll_fn;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use kiyome_raft::kv::{KvConfig, KvStateMachine};
use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::StreamNetworkFactory;
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use kiyome_raft::openraft::raft::{VoteRequest, VoteResponse};
use kiyome_raft::openraft::{BasicNode, Config, Raft, Vote};
use kiyome_rpc::{
    Conn, Handler, ListenerConfig, Report, RequestHeader, ResponseHeader, Router, SessionConfig,
    StreamReport, TlsInfo, TurmoilNet, ValueReader, serve, serve_session,
};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};
use tokio_util::sync::CancellationToken;
use unsu_rpc::{
    GROUP_LEN, Group, LISTENER_BUDGET, RaftConnector, Route, authorize_server_conn, dispatch_table,
    session_config,
};

/// The listener's port in the simulation (`rpc.md` §1: 8300 in the reference cluster).
pub const PORT: u16 = 8300;
/// One simulation step.
pub const TICK: Duration = Duration::from_millis(1);
pub const LONG: Duration = Duration::from_secs(60);

/// The name a server certificate carries: `server.<dc>.<domain>` (`rpc.md` §8.3, ruling M4c-Q22).
pub const SERVER_NAME: &str = "server.dc1.consul";
/// A client agent's certificate name, not valid for [`SERVER_NAME`].
pub const CLIENT_NAME: &str = "client.dc1.consul";

/// A simulation with a fixed link latency (turmoil's default is random).
pub fn sim<'a>() -> turmoil::Sim<'a> {
    turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(120))
        .tick_duration(TICK)
        .min_message_latency(TICK)
        .max_message_latency(TICK)
        .build()
}

/// A Raft connection's TLS info and serve outcome.
pub type RaftServed = (Option<TlsInfo>, std::io::Result<()>);

/// What the server host shares with the test.
#[derive(Clone, Default)]
pub struct Server {
    /// Every listener report, in order.
    pub reports: Arc<Mutex<Vec<Report<Route>>>>,
    /// Every session's stream report, in order.
    pub streams: Arc<Mutex<Vec<StreamReport>>>,
    /// Each Raft connection's TLS info and serve outcome.
    pub raft: Arc<Mutex<Vec<RaftServed>>>,
    /// The group ID each authorized Raft connection carried.
    pub groups: Arc<Mutex<Vec<[u8; GROUP_LEN]>>>,
    /// Each `Route::Rpc` session: the bytes the server read after the type byte, and
    /// `serve_session`'s result.
    pub sessions: Arc<Mutex<Vec<Session>>>,
}

/// A served session: the bytes it read and how it ended.
pub type Session = (Vec<u8>, Result<(), String>);

/// Records every byte read through it.
struct Tap {
    io: kiyome_rpc::BoxIo,
    read: Arc<Mutex<Vec<u8>>>,
}

impl AsyncRead for Tap {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let r = std::pin::Pin::new(&mut self.io).poll_read(cx, buf);
        self.read
            .lock()
            .unwrap()
            .extend_from_slice(&buf.filled()[before..]);
        r
    }
}

impl AsyncWrite for Tap {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// Serves `Route::Rpc` with `router` under `session_config(..)`, and `Route::Raft` with
/// `authorize_server_conn` and [`Server::serve_raft`] when a Raft node is given.
#[derive(Clone)]
pub struct Serving<R> {
    router: R,
    raft: Option<Raft<KvConfig>>,
    verify_server_hostname: bool,
    budget: Arc<Semaphore>,
    server: Server,
}

impl<R: Router> Handler<Route> for Serving<R> {
    async fn handle(&self, conn: Conn<Route>) {
        match (conn.route, &self.raft) {
            (Route::Rpc, _) => {
                // config.md §5.7: limits.rpc_client_timeout, 60 s by default.
                let mut cfg = session_config(Arc::clone(&self.budget), Duration::from_secs(60));
                let streams = Arc::clone(&self.server.streams);
                cfg.report = Some(Arc::new(move |r| streams.lock().unwrap().push(r)));
                let read = Arc::default();
                let tap = Tap {
                    io: conn.io,
                    read: Arc::clone(&read),
                };
                let r = serve_session(Box::new(tap), conn.peer, self.router.clone(), cfg).await;
                let read = std::mem::take(&mut *read.lock().unwrap());
                let r = r.map_err(|e| e.to_string());
                self.server.sessions.lock().unwrap().push((read, r));
            }
            (Route::Raft, Some(raft)) => {
                let tls = conn.tls.clone();
                let name = ServerName::try_from(SERVER_NAME).unwrap();
                let r =
                    match authorize_server_conn(tls.as_ref(), &name, self.verify_server_hostname) {
                        Ok(()) => self.server.serve_raft(raft, conn.io).await,
                        Err(reason) => Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            reason,
                        )),
                    };
                self.server.raft.lock().unwrap().push((tls, r));
            }
            _ => {}
        }
    }
}

/// How the server host is set up.
pub struct Setup<R> {
    pub router: R,
    pub cfg: ListenerConfig,
    /// Run a Raft node (`KvConfig`, node 1) and serve `0x55` with it.
    pub raft: bool,
    pub verify_server_hostname: bool,
}

impl<R: Router> Setup<R> {
    pub fn new(router: R) -> Self {
        Self {
            router,
            cfg: ListenerConfig::default(),
            raft: false,
            verify_server_hostname: false,
        }
    }
}

impl Server {
    /// Reads the group ID in front of the frame, then serves the frame.
    async fn serve_raft(
        &self,
        raft: &Raft<KvConfig>,
        mut io: kiyome_rpc::BoxIo,
    ) -> std::io::Result<()> {
        let mut group = [0; GROUP_LEN];
        io.read_exact(&mut group).await?;
        self.groups.lock().unwrap().push(group);
        kiyome_raft::network::serve(raft, io).await
    }

    /// Starts host `server` listening on [`PORT`] with `dispatch_table()`.
    pub fn start<R: Router>(sim: &mut turmoil::Sim<'_>, setup: Setup<R>) -> Self {
        let server = Self::default();
        let shared = server.clone();
        let dir = Arc::new(tempfile::tempdir().unwrap());
        sim.host("server", move || {
            let (s, dir) = (shared.clone(), Arc::clone(&dir));
            let (router, cfg) = (setup.router.clone(), setup.cfg.clone());
            let (with_raft, verify) = (setup.raft, setup.verify_server_hostname);
            async move {
                let raft = if with_raft {
                    Some(raft_node(dir.path().join("raft.redb")).await)
                } else {
                    None
                };
                let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
                let reports = Arc::clone(&s.reports);
                let serving = Serving {
                    router,
                    raft,
                    verify_server_hostname: verify,
                    budget: Arc::new(Semaphore::new(LISTENER_BUDGET)),
                    server: s,
                };
                serve(
                    TurmoilNet,
                    listener,
                    Arc::new(dispatch_table()),
                    cfg,
                    serving,
                    move |r| reports.lock().unwrap().push(r),
                    CancellationToken::new(),
                )
                .await;
                Ok(())
            }
        });
        server
    }

    pub fn reports(&self) -> Vec<Report<Route>> {
        self.reports.lock().unwrap().clone()
    }

    /// Waits until there are `n` reports and returns them.
    pub async fn wait_reports(&self, n: usize) -> Vec<Report<Route>> {
        wait_for(|| self.reports().len() >= n).await;
        self.reports()
    }

    /// Waits until `n` Raft connections were served.
    pub async fn wait_raft(&self, n: usize) {
        wait_for(|| self.raft.lock().unwrap().len() >= n).await;
    }
}

/// Polls `cond` every tick; panics after [`LONG`].
pub async fn wait_for(mut cond: impl FnMut() -> bool) {
    timeout(LONG, async {
        while !cond() {
            tokio::time::sleep(TICK).await;
        }
    })
    .await
    .unwrap();
}

/// A one-node Raft over `KvConfig` with its log in `path`; never initialised, it still votes.
pub async fn raft_node(path: PathBuf) -> Raft<KvConfig> {
    let store = RedbLogStore::<KvConfig>::open(&path).unwrap();
    let network = StreamNetworkFactory::new(RaftConnector {
        net: TurmoilNet,
        tls: None,
        timeout: LONG,
        group: Group::default(),
    });
    let config = Config {
        heartbeat_interval: 50,
        election_timeout_min: 300,
        election_timeout_max: 600,
        ..Default::default()
    };
    Raft::new(
        1,
        Arc::new(config.validate().unwrap()),
        network,
        store,
        KvStateMachine::default(),
    )
    .await
    .unwrap()
}

/// Connects to the server, retrying while it starts.
pub async fn connect() -> turmoil::net::TcpStream {
    for _ in 0..1000 {
        if let Ok(s) = turmoil::net::TcpStream::connect(("server", PORT)).await {
            return s;
        }
        tokio::time::sleep(TICK).await;
    }
    panic!("server did not start");
}

/// The server's address for `kiyome_rpc::dial`.
pub fn addr() -> String {
    format!("server:{PORT}")
}

/// Sends `bytes`, half-closes and returns everything the server sent until it closed.
pub async fn exchange(bytes: &[u8]) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut s = connect().await;
    // The server may close first (refusal): write errors are expected.
    let _ = s.write_all(bytes).await;
    let _ = s.shutdown().await;
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    out
}

/// A CA generated at run time; its key never leaves memory.
pub struct Pki {
    ca: CertificateDer<'static>,
    issuer: Issuer<'static, KeyPair>,
}

type Leaf = (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>);

impl Pki {
    pub fn new() -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = params.self_signed(&key).unwrap().der().clone();
        Self {
            ca,
            issuer: Issuer::new(params, key),
        }
    }

    fn leaf(&self, name: &str) -> Leaf {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec![name.to_owned()])
            .unwrap()
            .signed_by(&key, &self.issuer)
            .unwrap();
        (
            vec![cert.der().clone()],
            PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
    }

    fn roots(&self) -> Arc<RootCertStore> {
        let mut roots = RootCertStore::empty();
        roots.add(self.ca.clone()).unwrap();
        Arc::new(roots)
    }

    /// Server TLS for [`SERVER_NAME`] that requires a client certificate from this CA
    /// (`verify_incoming`).
    pub fn server(&self) -> Arc<ServerConfig> {
        let verifier = WebPkiClientVerifier::builder_with_provider(self.roots(), provider())
            .build()
            .unwrap();
        let (chain, key) = self.leaf(SERVER_NAME);
        let cfg = ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, key)
            .unwrap();
        Arc::new(cfg)
    }

    /// Client TLS trusting this CA, with a certificate for `name`, offering `alpn`.
    pub fn client(&self, name: &str, alpn: &[&str]) -> Arc<ClientConfig> {
        let (chain, key) = self.leaf(name);
        let mut cfg = ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(self.roots())
            .with_client_auth_cert(chain, key)
            .unwrap();
        cfg.alpn_protocols = alpn.iter().map(|p| p.as_bytes().to_vec()).collect();
        Arc::new(cfg)
    }

    /// A listener config with this server TLS, `verify_incoming` as `require_tls`.
    pub fn listener(&self, require_tls: bool) -> ListenerConfig {
        ListenerConfig {
            tls: Some(self.server()),
            require_tls,
            ..ListenerConfig::default()
        }
    }
}

/// aws-lc-rs, the provider of DEP-5.
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// `ClientTls` for `0x03` (`upgrade`) or native TLS, for [`SERVER_NAME`].
pub fn client_tls(config: Arc<ClientConfig>, upgrade: bool) -> kiyome_rpc::ClientTls {
    kiyome_rpc::ClientTls {
        byte: upgrade.then_some(0x03),
        config,
        server_name: ServerName::try_from(SERVER_NAME).unwrap(),
    }
}

/// A yamux client whose connection is driven on its own task.
pub struct Client {
    open: Option<mpsc::UnboundedSender<oneshot::Sender<yamux::Stream>>>,
    driver: JoinHandle<()>,
}

impl Client {
    pub fn new(io: impl AsyncRead + AsyncWrite + Unpin + Send + 'static) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<oneshot::Sender<yamux::Stream>>();
        let mut conn =
            yamux::Connection::new(io.compat(), yamux::Config::default(), yamux::Mode::Client);
        let driver = tokio::spawn(async move {
            let mut waiting = Vec::new();
            let close = poll_fn(|cx| {
                loop {
                    match rx.poll_recv(cx) {
                        Poll::Ready(Some(w)) => waiting.push(w),
                        Poll::Ready(None) => return Poll::Ready(true),
                        Poll::Pending => break,
                    }
                }
                while !waiting.is_empty() {
                    match conn.poll_new_outbound(cx) {
                        Poll::Ready(Ok(s)) => {
                            let _ = waiting.remove(0).send(s);
                        }
                        Poll::Ready(Err(_)) => return Poll::Ready(false),
                        Poll::Pending => break,
                    }
                }
                loop {
                    match conn.poll_next_inbound(cx) {
                        Poll::Ready(Some(Ok(_))) => {}
                        Poll::Ready(_) => return Poll::Ready(false),
                        Poll::Pending => return Poll::Pending,
                    }
                }
            })
            .await;
            if close {
                let _ = poll_fn(|cx| conn.poll_close(cx)).await;
            }
        });
        Self {
            open: Some(tx),
            driver,
        }
    }

    pub async fn stream(&self) -> Calls {
        let (tx, rx) = oneshot::channel();
        self.open.as_ref().unwrap().send(tx).unwrap();
        Calls(ValueReader::new(rx.await.unwrap().compat(), 8 << 20))
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

/// One client stream: write calls, read replies.
pub struct Calls(pub ValueReader<Compat<yamux::Stream>>);

impl Calls {
    pub async fn send_raw(&mut self, bytes: &[u8]) {
        let s = self.0.get_mut();
        s.write_all(bytes).await.unwrap();
        s.flush().await.unwrap();
    }

    pub async fn send(&mut self, seq: u64, method: &str, body: &[u8]) {
        self.send_raw(&request(seq, method, body)).await;
    }

    pub async fn recv(&mut self) -> (ResponseHeader, Vec<u8>) {
        let head = timeout(LONG, self.0.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let body = timeout(LONG, self.0.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        (kiyome_codec::from_slice(&head).unwrap(), body)
    }

    pub async fn call(&mut self, seq: u64, method: &str, body: &[u8]) -> (ResponseHeader, Vec<u8>) {
        self.send(seq, method, body).await;
        self.recv().await
    }

    /// The server half-closed the stream with a FIN: a clean EOF, no further value.
    pub async fn fin(&mut self) {
        let next = timeout(LONG, self.0.next()).await.unwrap();
        assert!(matches!(next, Ok(None)), "no clean EOF: {next:?}");
    }
}

/// A request header and body, the header in Consul's encoding (`rpc.md` §3).
pub fn request(seq: u64, method: &str, body: &[u8]) -> Vec<u8> {
    let head = RequestHeader {
        seq,
        service_method: method.to_owned(),
    };
    let mut out = kiyome_codec::to_vec_with(&head, kiyome_codec::Options::consul()).unwrap();
    out.extend_from_slice(body);
    out
}

/// A response header with `error`.
pub fn reply(seq: u64, method: &str, error: &str) -> ResponseHeader {
    ResponseHeader {
        error: error.to_owned(),
        seq,
        service_method: method.to_owned(),
    }
}

/// A peer address for sessions run without a listener.
pub const PEER: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 1);

/// Runs `serve_session` with `router` and `cfg` on an in-memory pipe; returns the client.
pub fn session<R: Router>(router: R, cfg: SessionConfig) -> Client {
    let (a, b) = tokio::io::duplex(8 << 20);
    tokio::spawn(serve_session(Box::new(b), PEER, router, cfg));
    Client::new(a)
}

/// Sends one `RequestVote` (term 1, candidate 2) through `connector`, as the Raft network does.
pub async fn vote(
    connector: RaftConnector<TurmoilNet>,
    addr: &str,
) -> Result<VoteResponse<u64>, String> {
    let mut factory = StreamNetworkFactory::<KvConfig, _>::new(connector);
    let mut net = factory.new_client(1, &BasicNode::new(addr)).await;
    net.vote(
        VoteRequest::new(Vote::new(1, 2), None),
        RPCOption::new(LONG),
    )
    .await
    .map_err(|e| e.to_string())
}

/// A plain or `0x03` Raft connector for the test PKI's `client`.
pub fn connector(tls: Option<Arc<ClientConfig>>) -> RaftConnector<TurmoilNet> {
    RaftConnector {
        net: TurmoilNet,
        tls: tls.map(|c| client_tls(c, true)),
        timeout: LONG,
        group: Group::default(),
    }
}

/// The leader address the stub answers.
pub const LEADER: &str = "10.0.0.1:8300";

/// The one forwarded call the stub takes.
pub const TARGET: unsu_rpc::Target = unsu_rpc::Target {
    group: [0xa1; unsu_rpc::GROUP_LEN],
    node: 0xb2,
};

/// Answers `Status.Leader` with [`LEADER`], `Status.Peers` with three addresses and every other
/// method with the empty map; records each request, raw body and charge it is handed.
#[derive(Debug, Clone, Default)]
pub struct Stub(pub Arc<Mutex<Seen>>);

/// Each request the stub was handed, with its raw body and the body's budget charge.
pub type Seen = Vec<(unsu_rpc::Request, Vec<u8>, usize)>;

impl unsu_rpc::Endpoints for Stub {
    fn call(
        &self,
        request: unsu_rpc::Request,
        body: kiyome_rpc::Body,
        _peer: SocketAddr,
        _forwarded: bool,
    ) -> impl std::future::Future<Output = kiyome_rpc::ChargedReply> + Send {
        let reply = match request.method() {
            unsu_rpc::Method::StatusLeader => unsu_rpc::status_leader_reply(Some(LEADER)),
            unsu_rpc::Method::StatusPeers => unsu_rpc::status_peers_reply(&peers()),
            _ => vec![0x80],
        };
        let charged = body.charged();
        self.0
            .lock()
            .unwrap()
            .push((request, body.into_vec(), charged));
        std::future::ready(Ok(kiyome_rpc::Body::new(reply)))
    }

    fn takes(&self, to: &unsu_rpc::Target) -> bool {
        *to == TARGET
    }
}

/// The stub's peers, not sorted and the leader not first.
pub fn peers() -> Vec<String> {
    ["10.0.0.3:8300", LEADER, "10.0.0.2:8300"]
        .map(String::from)
        .to_vec()
}

/// `RpcRouter` over the stub.
pub fn stub() -> unsu_rpc::RpcRouter<Stub> {
    unsu_rpc::RpcRouter(Stub::default())
}
