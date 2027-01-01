//! The network, behind a trait (CHK-002).

use std::collections::VecDeque;
use std::future::poll_fn;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::Semaphore;
use tokio::time::{Instant, timeout, timeout_at};
use tracing::warn;

use crate::Tls;
use crate::out::system;
use crate::tls::Connector;

/// The most names that are looked up at once: the system's call cannot be ended, and takes a thread until
/// it returns (ruling M11-Q13).
const LOOKUPS: usize = 64;

/// How often the log has it that they are all under way (unsu value).
const TELL_EVERY: Duration = Duration::from_secs(60);

/// The most addresses of a name that are tried.
const ADDRESSES: usize = 8;

/// The most sockets that one run has open at a time: that many addresses of a name are tried beside each other.
/// Who bounds the runs by the number of open files ([`Places::new`](crate::Places::new)) counts with it.
pub const SOCKETS: usize = 2;

/// How long an address may take until the next one is tried beside it (RFC 8305 §5).
const NEXT_ADDRESS: Duration = Duration::from_millis(250);

/// The most that is read at once: hyper has up to three such parts at a time.
const READ_MAX: usize = 16 << 10;

/// Bytes both ways.
pub trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

/// A connection.
pub struct Tcp {
    /// Its bytes.
    pub stream: Box<dyn Stream>,
    /// Who is at the other end.
    pub peer: SocketAddr,
}

/// Why there is no connection.
#[derive(Debug)]
pub enum DialError {
    /// The name of the host has no address, and why.
    Lookup(String),
    /// This address could not be reached.
    Connect(SocketAddr, io::Error),
}

/// An answer of [`Net`].
pub type Dialed<'a, T> = Pin<Box<dyn Future<Output = Result<T, DialError>> + Send + 'a>>;

/// The network that checks use. `host` is a name or an address, one of IPv6 without brackets. Neither has a
/// timeout of its own: they are dropped.
pub trait Net: Send + Sync {
    /// Connects.
    fn tcp<'a>(&'a self, host: &'a str, port: u16) -> Dialed<'a, Tcp>;
    /// A socket that sends to and hears from this address alone.
    fn udp<'a>(&'a self, host: &'a str, port: u16) -> Dialed<'a, (UdpSocket, SocketAddr)>;
}

/// The addresses of a name; their ports do not count.
type Resolve = dyn Fn(&str) -> io::Result<Vec<SocketAddr>> + Send + Sync;

/// The network of the system.
pub struct System {
    lookups: Arc<Semaphore>,
    resolve: Arc<Resolve>,
    /// When the log had it last that a run waits for a lookup.
    told: Mutex<Option<Instant>>,
}

impl Default for System {
    fn default() -> Self {
        Self::with_resolver(|host| {
            Ok(std::net::ToSocketAddrs::to_socket_addrs(&(host, 0))?.collect())
        })
    }
}

impl System {
    /// `resolve` may block.
    fn with_resolver(
        resolve: impl Fn(&str) -> io::Result<Vec<SocketAddr>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            lookups: Arc::new(Semaphore::new(LOOKUPS)),
            told: Mutex::default(),
            resolve: Arc::new(resolve),
        }
    }

    async fn addresses(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, DialError> {
        let error = |why: &str| DialError::Lookup(format!("lookup {host}: {why}"));
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        if self.lookups.available_permits() == 0 {
            let now = Instant::now();
            let told = &mut *(self.told.lock()).unwrap_or_else(PoisonError::into_inner);
            if told.is_none_or(|at| now - at >= TELL_EVERY) {
                *told = Some(now);
                // unsu text
                warn!(
                    "checks wait for the lookup of their names, and can fail for it: {LOOKUPS} others have no \
                     answer yet, as from a DNS server that is gone"
                );
            }
        }
        let place = Arc::clone(&self.lookups).acquire_owned().await;
        let place = place.map_err(|_| error("the agent stops"))?;
        let (resolve, name) = (Arc::clone(&self.resolve), host.to_owned());
        let found = tokio::task::spawn_blocking(move || {
            let found = resolve(&name);
            // Not when the run ends: the thread is taken until here.
            drop(place);
            found
        });
        let found = found.await.map_err(|_| error("the agent stops"))?;
        let mut found = found.map_err(|e| {
            let why = system(&e);
            // glibc and musl
            let is_none = ["not known", "does not resolve", "No address"];
            if is_none.iter().any(|t| why.contains(t)) {
                error("no such host")
            } else {
                error(&why)
            }
        })?;
        found.truncate(ADDRESSES);
        if found.is_empty() {
            return Err(error("no such host"));
        }
        // With the zone that an address of IPv6 can have.
        for peer in &mut found {
            peer.set_port(port);
        }
        Ok(found)
    }

    async fn connect(&self, host: &str, port: u16) -> Result<Tcp, DialError> {
        let mut rest = self.addresses(host, port).await?.into_iter();
        let mut dials = VecDeque::new();
        let mut first = None;
        loop {
            if let Some(peer) = rest.next() {
                if dials.len() == SOCKETS {
                    // It had its time, and is closed now.
                    dials.pop_front();
                }
                dials.push_back((peer, Box::pin(TcpStream::connect(peer))));
            }
            if dials.is_empty() {
                let none = || DialError::Lookup(format!("lookup {host}: no such host"));
                return Err(first.unwrap_or_else(none));
            }
            let one = poll_fn(|cx| {
                for (i, (peer, dial)) in dials.iter_mut().enumerate() {
                    if let Poll::Ready(done) = dial.as_mut().poll(cx) {
                        return Poll::Ready((i, *peer, done));
                    }
                }
                Poll::Pending
            });
            let one = if rest.len() > 0 {
                timeout(NEXT_ADDRESS, one).await.ok()
            } else {
                Some(one.await)
            };
            match one {
                Some((_, peer, Ok(stream))) => {
                    let stream = Box::new(stream);
                    return Ok(Tcp { stream, peer });
                }
                Some((i, peer, Err(e))) => {
                    dials.remove(i);
                    first.get_or_insert(DialError::Connect(peer, e));
                }
                None => {}
            }
        }
    }
}

impl Net for System {
    fn tcp<'a>(&'a self, host: &'a str, port: u16) -> Dialed<'a, Tcp> {
        Box::pin(self.connect(host, port))
    }

    fn udp<'a>(&'a self, host: &'a str, port: u16) -> Dialed<'a, (UdpSocket, SocketAddr)> {
        Box::pin(async move {
            let peer = self.addresses(host, port).await?.into_iter().next();
            let peer = peer.unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], port)));
            let any: SocketAddr = if peer.is_ipv4() {
                ([0, 0, 0, 0], 0).into()
            } else {
                ([0_u16; 8], 0).into()
            };
            let error = |e| DialError::Connect(peer, e);
            let socket = UdpSocket::bind(any).await.map_err(error)?;
            socket.connect(peer).await.map_err(error)?;
            Ok((socket, peer))
        })
    }
}

/// What of [`open`] did not go.
pub(crate) enum Step {
    Dial,
    Tls,
}

/// Why [`open`] has no connection.
pub(crate) struct NotOpen {
    pub(crate) step: Step,
    pub(crate) why: String,
    pub(crate) is_late: bool,
}

/// Connects to `addr` until `deadline`, with TLS if there is a `how`.
pub(crate) async fn open(
    net: &dyn Net,
    tls: &Connector,
    addr: &str,
    how: Option<&Tls>,
    alpn: Option<&[u8]>,
    deadline: Instant,
) -> Result<Opened, NotOpen> {
    let not = |step, is_late| move |why| NotOpen { step, why, is_late };
    let tcp = timeout_at(deadline, dial(net, addr)).await;
    let late = |_| not(Step::Dial, true)(format!("dial tcp {addr}: i/o timeout"));
    let tcp = tcp.map_err(late)?.map_err(not(Step::Dial, false))?;
    let peer = tcp.peer;
    let Some(how) = how else {
        return Ok(Opened {
            stream: tcp.stream,
            peer,
            alpn: None,
        });
    };
    // `dial` has taken it apart too.
    let host = split(addr).map_or(addr, |(host, _)| host);
    let stream = timeout_at(deadline, tls.connect(how, host, alpn, true, tcp)).await;
    let late = |_| not(Step::Tls, true)("context deadline exceeded".to_owned());
    let stream = stream.map_err(late)?.map_err(not(Step::Tls, false))?;
    let alpn = stream.get_ref().1.alpn_protocol().map(<[u8]>::to_vec);
    Ok(Opened {
        stream: Box::new(stream),
        peer,
        alpn,
    })
}

/// A connection of [`open`].
pub(crate) struct Opened {
    pub(crate) stream: Box<dyn Stream>,
    pub(crate) peer: SocketAddr,
    /// The protocol that the server chose.
    pub(crate) alpn: Option<Vec<u8>>,
}

/// The host and the port of `addr`; the errors are those of `checks.md` §5.1, behind `dial tcp: `.
pub(crate) fn split(addr: &str) -> Result<(&str, u16), String> {
    let missing = || format!("address {addr}: missing port in address");
    let (host, port) = addr.rsplit_once(':').ok_or_else(missing)?;
    let host = match host.strip_prefix('[') {
        Some(host) => host.strip_suffix(']').ok_or_else(missing)?,
        // An address of IPv6 without its brackets: nobody knows what is its port.
        None if host.contains(':') => {
            return Err(format!("address {addr}: too many colons in address"));
        }
        None => host,
    };
    let number = match port {
        "" => Some(0),
        _ if port.bytes().all(|b| b.is_ascii_digit()) => port.parse().ok(),
        _ => None,
    };
    let number = number.ok_or_else(|| format!("lookup tcp/{port}: unknown port"))?;
    Ok((host, number))
}

/// Connects to `addr`, or says why it could not, as `checks.md` §5.1 has it.
pub(crate) async fn dial(net: &dyn Net, addr: &str) -> Result<Tcp, String> {
    let (host, port) = split(addr).map_err(|e| format!("dial tcp: {e}"))?;
    net.tcp(host, port).await.map_err(|e| said("tcp", &e))
}

/// What a check says of `e`; `kind` is `tcp` or `udp`.
pub(crate) fn said(kind: &str, e: &DialError) -> String {
    match e {
        DialError::Lookup(why) => format!("dial {kind}: {why}"),
        DialError::Connect(peer, e) => format!("dial {kind} {peer}: connect: {}", system(e)),
    }
}

/// What a check says of an error of a connection to `peer`. Its own address and port are left out: the
/// output would be another one with every run (ruling M11-Q12).
pub(crate) fn lost(kind: &str, peer: SocketAddr, e: &io::Error) -> String {
    let what = match e.kind() {
        io::ErrorKind::UnexpectedEof => return "EOF".to_owned(),
        io::ErrorKind::BrokenPipe => "write",
        _ => "read",
    };
    format!("{what} {kind} {peer}: {what}: {}", system(e))
}

/// Runs `conn` as long as `work` needs it, and keeps how it ended. No task has it, so it is closed when a run
/// is dropped.
pub(crate) async fn beside<C: Future + Unpin, T>(
    conn: &mut C,
    over: &mut Option<C::Output>,
    work: impl Future<Output = T>,
) -> T {
    let mut work = pin!(work);
    poll_fn(|cx| {
        if over.is_none()
            && let Poll::Ready(end) = Pin::new(&mut *conn).poll(cx)
        {
            *over = Some(end);
        }
        work.as_mut().poll(cx)
    })
    .await
}

/// A connection that keeps the first bytes that came: hyper and h2 do not say what they
/// could not read.
pub(crate) struct Seen {
    stream: Box<dyn Stream>,
    /// Until something is written nothing is read, and here is who waits: to hyper an answer before the
    /// request is an error, and some targets do not read what they are asked.
    waits: Option<Waker>,
    is_asked: bool,
    first: First,
}

/// The first bytes of a [`Seen`].
#[derive(Clone, Default)]
pub(crate) struct First(Arc<Mutex<Vec<u8>>>);

impl First {
    pub(crate) fn get(&self) -> MutexGuard<'_, Vec<u8>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Seen {
    pub(crate) fn new(stream: Box<dyn Stream>) -> (Self, First) {
        let first = First::default();
        let seen = Self {
            stream,
            waits: None,
            is_asked: false,
            first: first.clone(),
        };
        (seen, first)
    }
}

impl AsyncRead for Seen {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.is_asked {
            self.waits = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let room = buf.remaining().min(READ_MAX);
        let mut part = ReadBuf::new(buf.initialize_unfilled_to(room));
        let read = Pin::new(&mut self.stream).poll_read(cx, &mut part);
        let new = part.filled();
        let mut first = self.first.get();
        let room = 256_usize.saturating_sub(first.len());
        first.extend(new.iter().take(room));
        drop(first);
        let new = new.len();
        buf.advance(new);
        read
    }
}

impl AsyncWrite for Seen {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(cx, bytes);
        if written.is_ready() {
            self.is_asked = true;
            if let Some(waker) = self.waits.take() {
                waker.wake();
            }
        }
        written
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::{TcpListener, TcpSocket};
    use tokio::task::JoinSet;

    use super::*;

    fn at(ip: [u8; 4]) -> SocketAddr {
        (ip, 0).into()
    }

    fn text(e: &DialError) -> String {
        said("tcp", e)
    }

    // req: CHK-001 (checks.md §5.1)
    #[test]
    fn addresses_are_split() {
        assert_eq!(split("h:80"), Ok(("h", 80)));
        assert_eq!(split("h:"), Ok(("h", 0)));
        assert_eq!(split("[::1]:80"), Ok(("::1", 80)));
        for (addr, why) in [
            ("h", "address h: missing port in address"),
            ("[::1:80", "address [::1:80: missing port in address"),
            ("::1:80", "address ::1:80: too many colons in address"),
            ("h:x", "lookup tcp/x: unknown port"),
            ("h:+1", "lookup tcp/+1: unknown port"),
            ("h:65536", "lookup tcp/65536: unknown port"),
        ] {
            assert_eq!(split(addr), Err(why.to_owned()));
        }
    }

    // req: CHK-002 (ruling M11-Q13)
    #[tokio::test]
    async fn a_dead_resolver_leaves_threads() {
        // They return at the end of the test, or the runtime would wait for them.
        let (end, gate) = std::sync::mpsc::channel::<()>();
        let gate = std::sync::Mutex::new(gate);
        let gate = move || drop(gate.lock().map(|g| g.recv()));
        let net = Arc::new(System::with_resolver(move |host| {
            if host == "dead" {
                gate();
            }
            Ok(vec![at([127, 0, 0, 1])])
        }));
        let told = || *net.told.lock().unwrap();
        assert!(net.tcp("other", 0).await.is_err());
        assert_eq!(told(), None);
        let mut runs = JoinSet::new();
        for _ in 0..1000 {
            let net = Arc::clone(&net);
            runs.spawn(async move {
                let run = net.tcp("dead", 1);
                tokio::time::timeout(Duration::from_millis(50), run).await
            });
        }
        while let Some(run) = runs.join_next().await {
            assert!(run.unwrap().is_err());
        }
        // The runs are over, their threads are not.
        let first = told();
        assert!(first.is_some());
        assert_eq!(net.lookups.available_permits(), 0);
        let other = tokio::task::spawn_blocking(|| 7);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), other)
                .await
                .unwrap()
                .unwrap(),
            7
        );
        // An address needs none.
        let refused = net.tcp("127.0.0.1", 0).await;
        assert!(matches!(refused, Err(DialError::Connect(..))));
        drop(end);
        let later = tokio::time::timeout(Duration::from_secs(10), net.tcp("other", 0)).await;
        assert!(matches!(later, Ok(Err(DialError::Connect(..)))));
        // The log does not have it again so soon.
        assert_eq!(told(), first);
    }

    // req: CHK-002
    #[tokio::test]
    async fn every_address_of_a_name_is_tried() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let found = |ips: &'static [[u8; 4]]| {
            System::with_resolver(move |_| Ok(ips.iter().map(|ip| at(*ip)).collect()))
        };
        // Only the last one listens.
        let net = found(&[[127, 0, 0, 3], [127, 0, 0, 2], [127, 0, 0, 1]]);
        let tcp = net.tcp("h", port).await.unwrap();
        assert_eq!(tcp.peer, listener.local_addr().unwrap());
        // None does: the first is named.
        let net = found(&[[127, 0, 0, 3], [127, 0, 0, 2]]);
        let e = net.tcp("h", port).await.err().unwrap();
        let want = format!("dial tcp 127.0.0.3:{port}: connect: connection refused");
        assert_eq!(text(&e), want);
        let e = found(&[]).tcp("h", port).await.err().unwrap();
        assert_eq!(text(&e), "dial tcp: lookup h: no such host");
        // Not more than eight.
        let many = |n| {
            System::with_resolver(move |_| {
                let mut ips = vec![at([127, 0, 0, 2]); n];
                ips.push(at([127, 0, 0, 1]));
                Ok(ips)
            })
        };
        assert!(many(7).tcp("h", port).await.is_ok());
        assert!(many(8).tcp("h", port).await.is_err());
    }

    // req: CHK-001 (checks.md §5.1)
    #[tokio::test]
    async fn a_name_that_is_none() {
        // RFC 6761 §6.4: never one. Without a network the system may say that it could not ask.
        let e = System::default()
            .tcp("nope.invalid", 1)
            .await
            .err()
            .unwrap();
        assert!(
            text(&e).starts_with("dial tcp: lookup nope.invalid: "),
            "{e:?}"
        );
        for why in [
            "failed to lookup address information: Name or service not known",
            "failed to lookup address information: Name does not resolve",
        ] {
            let net = System::with_resolver(move |_| Err(io::Error::other(why)));
            let e = net.tcp("nope.invalid", 1).await.err().unwrap();
            assert_eq!(text(&e), "dial tcp: lookup nope.invalid: no such host");
        }
        let net = System::with_resolver(|_| Err(io::Error::other("Try again")));
        let e = net.udp("h", 1).await.err().unwrap();
        assert_eq!(said("udp", &e), "dial udp: lookup h: try again");
    }

    /// How many dials of this machine to `port` hang (`proc_net_tcp(5)`: they are in state 2).
    fn dials(port: u16) -> usize {
        let all = std::fs::read_to_string("/proc/net/tcp").unwrap();
        let end = format!(":{port:04X} 02 ");
        let hang = all.lines().filter(|l| l.contains(&end));
        // By their own address: the kernel can show one twice if others come and go meanwhile.
        let own = hang.map(|l| l.split_whitespace().nth(1));
        own.collect::<std::collections::HashSet<_>>().len()
    }

    // req: CHK-002 (ruling M11-Q13)
    #[tokio::test]
    async fn a_run_has_two_sockets_at_most() {
        // A dial to a queue that is full hangs.
        let listener = TcpSocket::new_v4().unwrap();
        listener.bind(at([127, 0, 0, 1])).unwrap();
        let listener = listener.listen(0).unwrap();
        let peer = listener.local_addr().unwrap();
        let mut fill = Vec::new();
        while let Ok(stream) = timeout(NEXT_ADDRESS, TcpStream::connect(peer)).await {
            fill.push(stream.unwrap());
        }
        let started = Instant::now();
        let net = System::with_resolver(|_| Ok(vec![at([127, 0, 0, 1]); 8]));
        let mut run = net.tcp("h", peer.port());
        let mut most = 0;
        while started.elapsed() < 9 * NEXT_ADDRESS {
            let tick = timeout(Duration::from_millis(20), &mut run).await;
            assert!(tick.is_err());
            most = most.max(dials(peer.port()));
        }
        assert_eq!(most, SOCKETS);
        // An address that listens is reached behind some that hang.
        let good = TcpListener::bind(("127.0.0.2", peer.port())).await.unwrap();
        let net = System::with_resolver(|_| {
            let mut all = vec![at([127, 0, 0, 1]); 4];
            all.push(at([127, 0, 0, 2]));
            Ok(all)
        });
        let tcp = net.tcp("h", peer.port()).await.unwrap();
        assert_eq!(tcp.peer, good.local_addr().unwrap());
        drop(run);
        assert_eq!(dials(peer.port()), 0);
    }

    // req: CHK-002
    #[tokio::test]
    async fn the_zone_of_an_address_stays() {
        let with_zone = std::net::SocketAddrV6::new([0xfe80, 0, 0, 0, 0, 0, 0, 1].into(), 0, 0, 1);
        let net = System::with_resolver(move |host| {
            assert_eq!(host, "fe80::1%lo");
            Ok(vec![with_zone.into()])
        });
        let found = net.addresses("fe80::1%lo", 9).await.unwrap();
        assert_eq!(found[0].to_string(), "[fe80::1%1]:9");
    }

    // req: CHK-001 (ruling M11-Q12)
    #[test]
    fn a_lost_connection() {
        let peer = SocketAddr::from(([10, 0, 0, 1], 80));
        for (kind, want) in [
            (io::ErrorKind::UnexpectedEof, "EOF"),
            (
                io::ErrorKind::ConnectionReset,
                "read tcp 10.0.0.1:80: read: connection reset by peer",
            ),
            (
                io::ErrorKind::BrokenPipe,
                "write tcp 10.0.0.1:80: write: broken pipe",
            ),
        ] {
            assert_eq!(lost("tcp", peer, &io::Error::from(kind)), want);
        }
    }

    // req: CHK-001: TLS keeps what it could not send yet until a flush.
    #[tokio::test]
    async fn what_waits_is_sent() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, BufWriter, duplex};

        let (ours, mut theirs) = duplex(100);
        let (mut seen, _first) = Seen::new(Box::new(BufWriter::new(ours)));
        seen.write_all(b"asks").await.unwrap();
        seen.flush().await.unwrap();
        let mut got = [0; 4];
        let read = timeout(NEXT_ADDRESS, theirs.read_exact(&mut got)).await;
        read.expect("nothing was sent").unwrap();
        seen.shutdown().await.unwrap();
        let end = timeout(NEXT_ADDRESS, theirs.read(&mut got)).await;
        assert_eq!(end.expect("it is still open").unwrap(), 0);
        drop(seen);
    }
}
