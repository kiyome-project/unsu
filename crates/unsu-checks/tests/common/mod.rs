//! For the tests of the probes: what the recordings say, and a network in memory whose targets answer as
//! `fixtures/server/m11/target.py`.
#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing
)] // each test crate uses a different part

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use serde_json::Value;
use tokio::io::{
    AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, DuplexStream, ReadBuf,
};
use tokio::net::UdpSocket;
use tokio::time::sleep;
use tokio_rustls::TlsAcceptor;
use unsu_checks::{
    DialError, Dialed, Net, Plan, Probe, Runner, Runs as _, State, Status, Stream, Tcp, Tls,
    TlsFiles,
};

pub const S: Duration = Duration::from_secs(1);

/// The target's address in `c1`.
pub const T: &str = "10.92.131.1";

/// A check of a recording.
pub struct Row {
    pub name: String,
    pub definition: Value,
    /// Status and `Output`, in the order in which they came.
    pub results: Vec<(String, Output)>,
    /// What the target saw.
    pub requests: Vec<Value>,
}

/// An `Output` as `bench.py` wrote it.
#[derive(Debug, PartialEq)]
pub enum Output {
    Whole(String),
    /// Its bytes, its first 250 characters and its last ones.
    Long(usize, String, String),
}

impl Output {
    pub fn of(text: &str) -> Self {
        let chars: Vec<char> = text.chars().collect();
        if chars.len() <= 500 {
            return Self::Whole(text.to_owned());
        }
        let (first, last) = (&chars[..250], &chars[chars.len() - 250..]);
        Self::Long(text.len(), first.iter().collect(), last.iter().collect())
    }
}

/// The checks of a log, those behind the line `after`.
pub fn recorded(log: &str, after: &str) -> Vec<Row> {
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/server/m11/logs/"
    );
    let text = std::fs::read_to_string(format!("{dir}{log}")).unwrap();
    let mut rows: Vec<Row> = Vec::new();
    for line in text[text.find(after).unwrap()..].lines().skip(1) {
        // The time
        let line = line.trim_start();
        let line = line.split_once(' ').map_or("", |(_, l)| l.trim_start());
        if line.starts_with("==") {
            break;
        }
        if let Some(line) = line.strip_prefix("## ") {
            let Some((name, rest)) = line.split_once(" {") else {
                break;
            };
            let definition = rest.rsplit_once(" -> ").unwrap().0;
            rows.push(Row {
                name: name.to_owned(),
                definition: serde_json::from_str(&format!("{{{definition}")).unwrap(),
                results: Vec::new(),
                requests: Vec::new(),
            });
            continue;
        }
        let Some(row) = rows.last_mut() else {
            continue;
        };
        if let Some((_, request)) = line.split_once("target: {") {
            let request: Value = serde_json::from_str(&format!("{{{request}")).unwrap();
            if request["what"] == "request" {
                row.requests.push(request);
            }
        } else if line.starts_with(['+', '-'])
            && let Some((state, rest)) = line.split_once(", ")
        {
            let status = state.rsplit(' ').next().unwrap();
            if let Some((bytes, rest)) = rest.split_once(" bytes: ") {
                let (first, rest) = python(rest);
                let (last, _) = python(rest.strip_prefix(" ... ").unwrap());
                let output = Output::Long(bytes.parse().unwrap(), first, last);
                row.results.push((status.to_owned(), output));
            } else if rest.starts_with(['\'', '"']) {
                let output = python(rest).0;
                // Before the first run
                if !output.is_empty() {
                    row.results.push((status.to_owned(), Output::Whole(output)));
                }
            }
        }
    }
    assert!(!rows.is_empty());
    rows
}

/// A string as Python writes it at the start of `text`, and what follows.
fn python(text: &str) -> (String, &str) {
    let mut chars = text.char_indices();
    let quote = chars.next().unwrap().1;
    let mut out = String::new();
    while let Some((at, c)) = chars.next() {
        match c {
            c if c == quote => return (out, &text[at + 1..]),
            '\\' => match chars.next().unwrap().1 {
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                'x' => {
                    let hex: String = (0..2).map(|_| chars.next().unwrap().1).collect();
                    out.push(char::from(u8::from_str_radix(&hex, 16).unwrap()));
                }
                c => out.push(c),
            },
            c => out.push(c),
        }
    }
    panic!("no end: {text}")
}

/// `recorded`, but without what unsu leaves out (ruling M11-Q12): the own address and port of a connection,
/// the resolver that was asked, and the password.
pub fn without(recorded: &str) -> String {
    let mut text = recorded.replace(" on 10.92.131.1:53:", ":");
    text = text.replace("me:unsu-test-key@", "me:***@");
    if let Some((before, after)) = text.split_once("->") {
        let before = before.rsplit_once(' ').unwrap().0;
        text = format!("{before} {after}");
    }
    text
}

/// The plan of a definition.
pub fn plan(definition: &Value) -> Plan {
    let text = |key: &str| definition[key].as_str().unwrap_or_default().to_owned();
    let is = |key: &str| definition[key] == true;
    let tls = || Tls {
        name: text("TLSServerName"),
        skip_verify: is("TLSSkipVerify"),
    };
    let texts = |list: &Value| -> Vec<String> {
        let list = list.as_array().unwrap().iter();
        list.map(|t| t.as_str().unwrap().to_owned()).collect()
    };
    let has = |key: &str| definition.get(key).is_some();
    let probe = if has("HTTP") {
        let header = definition["Header"].as_object();
        let header = header.into_iter().flatten();
        Probe::Http {
            url: text("HTTP"),
            method: text("Method"),
            header: header.map(|(k, v)| (k.clone(), texts(v))).collect(),
            body: text("Body"),
            redirects: !is("DisableRedirects"),
            tls: tls(),
        }
    } else if has("TCP") {
        Probe::Tcp {
            addr: text("TCP"),
            tls: is("TCPUseTLS").then(tls),
        }
    } else if has("UDP") {
        Probe::Udp { addr: text("UDP") }
    } else if has("GRPC") {
        Probe::Grpc {
            addr: text("GRPC"),
            tls: is("GRPCUseTLS").then(tls),
        }
    } else if has("DockerContainerID") {
        Probe::Docker {
            container: text("DockerContainerID"),
            args: texts(&definition["ScriptArgs"]),
        }
    } else if has("ScriptArgs") || has("Args") {
        let key = if has("Args") { "Args" } else { "ScriptArgs" };
        Probe::Script {
            args: texts(&definition[key]),
        }
    } else {
        Probe::H2Ping {
            addr: text("H2PING"),
            tls: (definition["H2PingUseTLS"] != false).then(tls),
        }
    };
    let time = |key: &str| {
        let time = text(key);
        // Without one: zero
        Duration::from_secs(time.trim_end_matches('s').parse().unwrap_or_default())
    };
    let max = definition["OutputMaxSize"].as_u64().unwrap_or_default();
    let max = usize::try_from(max).unwrap();
    Plan::new(probe, time("Interval"), time("Timeout"), max)
}

/// A step of an answer.
#[derive(Clone)]
pub enum Step {
    Send(Vec<u8>),
    /// So often
    Again(Vec<u8>, usize),
    Wait(Duration),
    Close,
    Reset,
}

pub fn send(text: &str) -> Step {
    Step::Send(text.as_bytes().to_vec())
}

/// A frame of HTTP/2 (RFC 9113 §4.1).
pub fn frame(kind: u8, flags: u8, stream: u8, data: &[u8]) -> Vec<u8> {
    let length = u32::try_from(data.len()).unwrap().to_be_bytes();
    let head = [
        length[1], length[2], length[3], kind, flags, 0, 0, 0, stream,
    ];
    [&head, data].concat()
}

/// `answer` of `bench.py`
pub fn answer(code: &str, body: &str, head: &str) -> Step {
    let length = body.len();
    send(&format!(
        "HTTP/1.1 {code}\r\n{head}Content-Length: {length}\r\n\r\n{body}"
    ))
}

/// The end of a connection whose other end can reset it.
struct Side {
    stream: DuplexStream,
    is_reset: Arc<AtomicBool>,
}

impl AsyncRead for Side {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut self.stream).poll_read(cx, buf);
        if matches!(read, Poll::Ready(Ok(())))
            && buf.filled().len() == before
            && self.is_reset.load(Ordering::SeqCst)
        {
            return Poll::Ready(Err(io::Error::from_raw_os_error(104)));
        }
        read
    }
}

impl AsyncWrite for Side {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        // What is sent to somebody who has left arrives nowhere; the next read says so.
        match Pin::new(&mut self.stream).poll_write(cx, bytes) {
            Poll::Ready(Err(_)) => Poll::Ready(Ok(bytes.len())),
            other => other,
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// A server of a test, with the connection and what is known of its TLS.
pub type Serve = dyn Fn(Box<dyn Stream>, Option<String>) -> Pin<Box<dyn Future<Output = ()> + Send>>
    + Send
    + Sync;

/// What a port does with its connections.
#[derive(Clone)]
pub enum Port {
    /// Answers each request by its path.
    Http,
    /// Does this at once.
    Does(Vec<Step>),
    /// Is served by a test.
    Served(Arc<Serve>),
    Refuses,
    /// Its packets vanish.
    Drops,
}

/// A request that a target has read.
#[derive(Clone, Default)]
pub struct Request {
    pub port: u16,
    pub head: Vec<String>,
    pub body: String,
    /// The name, the version, the protocol and the certificate, as `target.py` has them.
    pub tls: Option<String>,
}

impl Request {
    pub fn path(&self) -> &str {
        self.head[0].split(' ').nth(1).unwrap()
    }
    pub fn has(&self, name: &str) -> bool {
        let name = format!("{}:", name.to_ascii_lowercase());
        let mut head = self.head.iter().map(|l| l.to_ascii_lowercase());
        head.any(|l| l.starts_with(&name))
    }
}

/// What a port does, and its TLS.
type Ports = dyn Fn(u16) -> (Port, Option<Arc<ServerConfig>>) + Send + Sync;
type Answers = dyn Fn(&Request, usize) -> Vec<Step> + Send + Sync;

/// A network in memory.
pub struct Fake {
    ports: Box<Ports>,
    /// To a request, with the number of those of its path before it.
    answers: Arc<Answers>,
    pub requests: Arc<Mutex<Vec<Request>>>,
    /// The connections that are open.
    pub open: Arc<()>,
    /// The names that were looked up.
    pub hosts: Mutex<Vec<String>>,
}

impl Fake {
    pub fn new(
        ports: impl Fn(u16) -> (Port, Option<Arc<ServerConfig>>) + Send + Sync + 'static,
        answers: impl Fn(&Request, usize) -> Vec<Step> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            ports: Box::new(ports),
            answers: Arc::new(answers),
            requests: Arc::default(),
            open: Arc::default(),
            hosts: Mutex::default(),
        })
    }

    /// Every port answers requests with `answers`.
    pub fn http(answers: impl Fn(&Request) -> Vec<Step> + Send + Sync + 'static) -> Arc<Self> {
        Self::new(|_| (Port::Http, None), move |r, _| answers(r))
    }

    /// Every request gets these steps.
    pub fn always(steps: Vec<Step>) -> Arc<Self> {
        Self::http(move |_| steps.clone())
    }

    pub fn seen(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }

    async fn serve(self: Arc<Self>, port: u16, side: DuplexStream, is_reset: Arc<AtomicBool>) {
        let _open = Arc::clone(&self.open);
        let (what, tls) = (self.ports)(port);
        let (mut stream, tls): (Box<dyn Stream>, _) = match tls {
            None => (Box::new(side), None),
            Some(config) => match TlsAcceptor::from(config).accept(side).await {
                Ok(stream) => {
                    let conn = stream.get_ref().1;
                    let name = conn.server_name().unwrap_or("None").to_owned();
                    let alpn = conn.alpn_protocol().map(String::from_utf8_lossy);
                    let alpn = alpn.as_deref().unwrap_or("None").to_owned();
                    let shown = if conn.peer_certificates().is_some() {
                        ", shows a certificate target.test"
                    } else {
                        ""
                    };
                    let text = format!("{name} TLSv1.3 ALPN {alpn}{shown}");
                    (Box::new(stream), Some(text))
                }
                // As a socket that is closed with bytes that nobody has read.
                Err(_) => return is_reset.store(true, Ordering::SeqCst),
            },
        };
        match what {
            Port::Does(steps) => {
                act(&mut stream, steps, &is_reset).await;
            }
            Port::Served(serve) => serve(stream, tls).await,
            _ => {
                while let Some(mut request) = read_request(&mut stream).await {
                    request.port = port;
                    request.tls.clone_from(&tls);
                    let before = {
                        let mut all = self.requests.lock().unwrap();
                        all.push(request.clone());
                        let path = request.path();
                        all.iter().filter(|r| r.path() == path).count() - 1
                    };
                    let steps = (self.answers)(&request, before);
                    if !act(&mut stream, steps, &is_reset).await {
                        break;
                    }
                }
            }
        }
    }
}

async fn read_request(stream: &mut Box<dyn Stream>) -> Option<Request> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.ok()?);
    }
    let head = String::from_utf8(head).unwrap();
    let head: Vec<_> = head.trim_end().split("\r\n").map(str::to_owned).collect();
    // What follows the first line of HTTP/2 has no path.
    head[0].split(' ').nth(1)?;
    let length = head.iter().find_map(|l| l.strip_prefix("Content-Length: "));
    let mut body = vec![0; length.map_or(0, |l| l.parse().unwrap())];
    stream.read_exact(&mut body).await.ok()?;
    let body = String::from_utf8(body).unwrap();
    Some(Request {
        head,
        body,
        ..Request::default()
    })
}

/// Whether the connection stays.
async fn act(stream: &mut Box<dyn Stream>, steps: Vec<Step>, is_reset: &AtomicBool) -> bool {
    for step in steps {
        match step {
            Step::Send(bytes) => {
                if stream.write_all(&bytes).await.is_err() {
                    return false;
                }
            }
            Step::Again(bytes, times) => {
                for _ in 0..times {
                    if stream.write_all(&bytes).await.is_err() {
                        return false;
                    }
                }
            }
            Step::Wait(time) => sleep(time).await,
            Step::Close => return false,
            Step::Reset => {
                is_reset.store(true, Ordering::SeqCst);
                return false;
            }
        }
    }
    // Until the other end goes.
    let _ = stream.flush().await;
    true
}

/// [`Fake`] as [`Net`].
pub struct On(pub Arc<Fake>);

impl Net for On {
    fn tcp<'a>(&'a self, host: &'a str, port: u16) -> Dialed<'a, Tcp> {
        Box::pin(async move {
            self.0.hosts.lock().unwrap().push(host.to_owned());
            if host == "nope.invalid" {
                let why = format!("lookup {host}: no such host");
                return Err(DialError::Lookup(why));
            }
            let ip = host.parse().unwrap_or(T.parse::<IpAddr>().unwrap());
            let peer = SocketAddr::new(ip, port);
            match (self.0.ports)(port).0 {
                Port::Refuses => {
                    let e = io::Error::from_raw_os_error(111);
                    return Err(DialError::Connect(peer, e));
                }
                Port::Drops => std::future::pending().await,
                _ => {}
            }
            let (stream, side) = tokio::io::duplex(16 << 10);
            let is_reset = Arc::new(AtomicBool::new(false));
            tokio::spawn(Arc::clone(&self.0).serve(port, side, Arc::clone(&is_reset)));
            let stream = Box::new(Side { stream, is_reset });
            Ok(Tcp { stream, peer })
        })
    }

    fn udp<'a>(&'a self, _: &'a str, _: u16) -> Dialed<'a, (UdpSocket, SocketAddr)> {
        unreachable!("no test of this network has UDP")
    }
}

/// A runner on `net` with the certificates of the system.
pub fn runner(net: &Arc<Fake>) -> Runner {
    runner_with(net, TlsFiles::default())
}

pub fn runner_with(net: &Arc<Fake>, tls: TlsFiles) -> Runner {
    Runner::new(Arc::new(On(Arc::clone(net))), tls).unwrap()
}

/// `cargo test` runs tests side by side in one process, and what the others take or start would count.
pub fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// For what needs no [`Fake`]: programs and Docker.
pub fn local() -> Runner {
    let net = Arc::new(unsu_checks::System::default());
    Runner::new(net, TlsFiles::default()).unwrap()
}

/// Status and output of one run.
pub async fn run(runner: &Runner, plan: &Plan) -> (Status, String) {
    let State { status, output } = runner.run(plan).await;
    (status, output)
}

/// Certificates: a CA, and one of it for `target.test` and the address.
pub struct Pki {
    pub ca: CertificateDer<'static>,
    cert: CertificateDer<'static>,
    key: Vec<u8>,
}

impl Pki {
    pub fn new(ip: &str) -> Self {
        let mut ca = CertificateParams::default();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate().unwrap()).unwrap();
        let key = KeyPair::generate().unwrap();
        let names = vec!["target.test".to_owned(), ip.to_owned()];
        let cert = CertificateParams::new(names).unwrap();
        let cert = cert.signed_by(&key, &ca).unwrap();
        Self {
            ca: ca.der().clone(),
            cert: cert.der().clone(),
            key: key.serialize_der(),
        }
    }

    fn own(&self) -> (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>) {
        let key = PrivateKeyDer::Pkcs8(self.key.clone().into());
        (vec![self.cert.clone()], key)
    }

    /// For an agent with `enable_agent_tls_for_checks`.
    pub fn files(&self, has_own: bool) -> TlsFiles {
        TlsFiles {
            ca: vec![self.ca.clone()],
            own: has_own.then(|| self.own()),
        }
    }

    /// A server that asks for a certificate and takes none too.
    pub fn server(&self, alpn: &[&str]) -> Arc<ServerConfig> {
        let mut roots = RootCertStore::empty();
        roots.add(self.ca.clone()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let clients =
            WebPkiClientVerifier::builder_with_provider(roots.into(), Arc::clone(&provider));
        let clients = clients.allow_unauthenticated().build().unwrap();
        let (chain, key) = self.own();
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(clients);
        let mut config = config.with_single_cert(chain, key).unwrap();
        config.alpn_protocols = alpn.iter().map(|p| p.as_bytes().to_vec()).collect();
        Arc::new(config)
    }
}
