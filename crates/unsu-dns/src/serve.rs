//! The listeners. Each UDP socket and each TCP listener has a task, and so has each lookup over UDP
//! and each connection.
//!
//! What a flood can take is bounded (rulings: M6-Q20, Q21): 16 lookups at a time for each transport,
//! so that neither stops the other, and 1024 connections. A lookup ends after 10 s. At most 8 of the
//! 16 have long work, as for a large reply: these wait for the permits for long reads, over both
//! transports and with the API. The UDP packets that wait are in the buffer of the kernel, which
//! drops what is too much.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, Interest};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, warn};
use unsu_server::{Conns, Full, Rare};

use crate::Dns;
use crate::packet::{LARGEST_QUERY, LARGEST_UDP_QUERY};

/// The lookups at a time, once for UDP and once for TCP (unsu value; ruling: M6-Q20).
const LOOKUPS: usize = 16;
/// The connections of one client, and of all (unsu values; ruling: M6-Q21), but of all at most an
/// eighth of the files that may be open: the API has half of them and the RPC port a quarter.
const CONNS_OF_CLIENT: u32 = 64;
const CONNS: u64 = 1024;
/// How long a connection may take for the next query, and to take an answer (unsu value; ruling:
/// M6-Q21).
const CLIENT_TIME: Duration = Duration::from_secs(10);
/// The wait after an error of a socket, which may last (unsu value).
const RETRY: Duration = Duration::from_millis(10);
/// The wait before a refusal for want of a place for long work goes out over TCP: else its client
/// asks again at once, and that takes the time of all others (unsu value; ruling: M6-Q20).
const REFUSAL: Duration = Duration::from_secs(1);
/// The time for lookups under way at the stop (unsu value; ruling: M6-Q28).
const GRACE: Duration = Duration::from_secs(1);

/// The running listeners. Without [`DnsServer::shutdown`] they run on.
pub struct DnsServer(Serving);

/// What the tasks share.
#[derive(Clone)]
struct Serving {
    dns: Dns,
    /// The places for lookups. Nobody closes them, so taking one does not fail.
    udp: Arc<Semaphore>,
    tcp: Arc<Semaphore>,
    conns: Conns,
    all_conns: u64,
    tasks: TaskTracker,
    /// Nothing more is accepted or read.
    stopping: CancellationToken,
    /// What is still at work is dropped.
    over: CancellationToken,
    errors: Rare,
    refused: Rare,
}

impl DnsServer {
    /// Answers on all sockets with `dns`.
    ///
    /// # Panics
    /// Outside of a tokio runtime.
    #[must_use]
    pub fn start(udp: Vec<UdpSocket>, tcp: Vec<TcpListener>, dns: Dns) -> Self {
        let serving = Serving::new(dns);
        for socket in udp {
            serving.listen(serving.clone().packets(Arc::new(socket)));
        }
        for listener in tcp {
            serving.listen(serving.clone().accept(listener));
        }
        Self(serving)
    }

    /// Closes the sockets. Lookups under way have a second to answer (ruling: M6-Q28).
    pub async fn shutdown(self) {
        let Serving {
            tasks,
            stopping,
            over,
            ..
        } = self.0;
        stopping.cancel();
        tasks.close();
        if timeout(GRACE, tasks.wait()).await.is_err() {
            over.cancel();
            // Dropped at once, but for one that is computing.
            let _ = timeout(GRACE, tasks.wait()).await;
        }
    }
}

impl Serving {
    fn new(dns: Dns) -> Self {
        Self {
            dns,
            udp: Arc::new(Semaphore::new(LOOKUPS)),
            tcp: Arc::new(Semaphore::new(LOOKUPS)),
            conns: Conns::default(),
            // The system does not refuse this; 1024 is its usual limit.
            all_conns: (unsu_sys::open_files().unwrap_or(1024) / 8).min(CONNS),
            tasks: TaskTracker::new(),
            stopping: CancellationToken::new(),
            over: CancellationToken::new(),
            errors: Rare::default(),
            refused: Rare::default(),
        }
    }

    /// Runs `listener` until the stop.
    fn listen(&self, listener: impl Future<Output = ()> + Send + 'static) {
        let stopping = self.stopping.clone();
        self.tasks
            .spawn(stopping.run_until_cancelled_owned(listener));
    }

    /// Runs `work` to its end, or to that of the time at the stop.
    fn work(&self, work: impl Future<Output = ()> + Send + 'static) {
        let over = self.over.clone();
        self.tasks.spawn(over.run_until_cancelled_owned(work));
    }

    /// Logs an error of a socket and waits: it can come again at once, as with no memory or file
    /// left.
    async fn failed(&self, on: io::Result<SocketAddr>, e: io::Error) {
        if let Some(left_out) = self.errors.due() {
            // unsu text
            warn!(left_out, on = ?on.ok(), "DNS cannot receive: {e}");
        }
        sleep(RETRY).await;
    }

    async fn packets(self, socket: Arc<UdpSocket>) {
        // One byte more than a query may have, which tells that it is longer.
        let mut packet = [0; LARGEST_UDP_QUERY + 1];
        // On all addresses a reply names the one that was asked as its source: the system picks
        // another one, and the client drops what comes from there (ruling: M6-Q24).
        let on_all = socket.local_addr().is_ok_and(|a| a.ip().is_unspecified());
        if on_all && let Err(e) = unsu_sys::local_addresses(&socket) {
            self.failed(socket.local_addr(), e).await;
        }
        loop {
            // The place comes first, so that what waits is in the kernel (ruling: M6-Q20); but a
            // socket that nobody asks holds none.
            let ready = socket.readable().await;
            let place = Arc::clone(&self.udp).acquire_owned().await;
            let receive = || unsu_sys::receive_at(&socket, &mut packet);
            let receive = || socket.try_io(Interest::READABLE, receive);
            let (len, client, asked) = match ready.and_then(|()| receive()) {
                Ok(received) => received,
                // As after a packet with a bad checksum.
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => {
                    drop(place);
                    self.failed(socket.local_addr(), e).await;
                    continue;
                }
            };
            let query = packet.get(..len).unwrap_or_default().to_vec();
            let (dns, socket) = (self.dns.clone(), Arc::clone(&socket));
            self.work(async move {
                let _place = place;
                if let Some(reply) = dns.answer(&query, client, false).await {
                    // Without a wait: a full buffer, or a host that cannot be reached, costs this
                    // client its reply and nobody a place.
                    let send = || unsu_sys::send_from(&socket, &reply, client, asked);
                    if let Err(e) = socket.try_io(Interest::WRITABLE, send) {
                        debug!(%client, "a DNS reply was not sent: {e}");
                    }
                }
            });
        }
    }

    async fn accept(self, listener: TcpListener) {
        loop {
            let (io, client) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(e) => {
                    self.failed(listener.local_addr(), e).await;
                    continue;
                }
            };
            let place = match self
                .conns
                .take(client.ip(), CONNS_OF_CLIENT, self.all_conns)
            {
                Ok(place) => place,
                Err(full) => {
                    if let Some(left_out) = self.refused.due() {
                        let whose = match full {
                            Full::Client => "one client",
                            Full::All => "all clients",
                        };
                        // unsu text
                        warn!(left_out, %client, "closed: too many DNS connections of {whose}");
                    }
                    continue;
                }
            };
            // Else a small answer can wait for the client's delayed ACK. The socket works without.
            let _ = io.set_nodelay(true);
            let serving = self.clone();
            self.work(async move {
                let _place = place;
                serving.connection(io, client).await;
            });
        }
    }

    /// Answers the queries on `io` one after the other, until one is bad or a time is over (ruling:
    /// M6-Q21).
    async fn connection(self, mut io: impl AsyncRead + AsyncWrite + Unpin, client: SocketAddr) {
        loop {
            let query = timeout(CLIENT_TIME, read_query(&mut io));
            let Some(Ok(Some(query))) = self.stopping.run_until_cancelled(query).await else {
                return;
            };
            let (reply, is_refusal) = {
                let _place = self.tcp.acquire().await;
                self.dns.reply(&query, client, true).await
            };
            if is_refusal {
                self.stopping.run_until_cancelled(sleep(REFUSAL)).await;
            }
            let Some(reply) = reply else { continue };
            // RFC 1035 §4.2.2
            let Ok(len) = u16::try_from(reply.len()) else {
                return;
            };
            let framed = [&len.to_be_bytes(), reply.as_slice()].concat();
            // A slow client holds the answer once, not twice.
            drop(reply);
            let Ok(Ok(())) = timeout(CLIENT_TIME, io.write_all(&framed)).await else {
                return;
            };
        }
    }
}

/// The next query; `None` at the end, or for a length that no query has.
async fn read_query(io: &mut (impl AsyncRead + Unpin)) -> Option<Vec<u8>> {
    // RFC 1035 §4.2.2
    let len = usize::from(io.read_u16().await.ok()?);
    if !(1..=LARGEST_QUERY).contains(&len) {
        return None;
    }
    let mut query = vec![0; len];
    io.read_exact(&mut query).await.ok()?;
    Some(query)
}

#[cfg(test)]
mod tests {
    use hickory_proto::op::{Message, ResponseCode};
    use hickory_proto::rr::RecordType;
    use tokio::io::duplex;
    use tokio::time::Instant;

    use super::*;
    use crate::common::{client, dns, on_loopback, query};

    /// Bytes, each after some seconds.
    type Sends<'a> = &'a [(u64, &'a [u8])];

    /// A length and as many bytes.
    fn framed(query: &[u8]) -> Vec<u8> {
        let len = u16::try_from(query.len()).unwrap();
        [&len.to_be_bytes(), query].concat()
    }

    // req: DNS-006, SEC-007
    #[tokio::test(start_paused = true)]
    async fn a_connection_ends_when_its_client_does_nothing() {
        // ruling: M6-Q21
        const SECOND: Duration = Duration::from_secs(1);
        let (server, _dir) = on_loopback(false).await;
        let serving = Serving::new(dns(&server, ""));
        let whole = framed(&query("example.com", RecordType::A));
        let (half, rest) = whole.split_at(whole.len() / 2);
        let garbage = framed(&[0; LARGEST_QUERY]);
        // What the client sends; how much of the answers there is room for; the second of the end.
        let table: [(&str, Sends<'_>, usize, u64); 9] = [
            ("silent", &[], 8192, 10),
            ("half a length", &[(1, &[0])], 8192, 10),
            ("half a query", &[(9, half)], 8192, 10),
            ("in two parts", &[(4, half), (5, rest)], 8192, 19),
            ("two queries", &[(9, &whole), (9, &whole)], 8192, 28),
            ("reads nothing", &[(3, &whole)], 8, 13),
            ("length 0", &[(2, &[0, 0, 1])], 8192, 2),
            ("length 4097", &[(2, &[0x10, 1])], 8192, 2),
            ("length 4096", &[(2, &garbage)], 8192, 12),
        ];
        for (what, sends, room, end) in table {
            let (mut ours, theirs) = duplex(room);
            let start = Instant::now();
            let ended = tokio::spawn(serving.clone().connection(theirs, client()));
            for (after, bytes) in sends {
                sleep(SECOND * u32::try_from(*after).unwrap()).await;
                ours.write_all(bytes).await.unwrap();
            }
            ended.await.unwrap();
            assert_eq!(start.elapsed().as_secs(), end, "{what}");
        }
    }

    // req: DNS-006
    #[tokio::test(start_paused = true)]
    async fn an_error_is_logged_once_and_waited_for() {
        let (server, _dir) = on_loopback(false).await;
        let serving = Serving::new(dns(&server, ""));
        let start = Instant::now();
        for _ in 0..3 {
            let on = Ok(client());
            serving.failed(on, io::ErrorKind::OutOfMemory.into()).await;
        }
        assert_eq!(start.elapsed(), RETRY * 3);
        assert_eq!(serving.errors.due(), None);
    }

    // req: DNS-006, SEC-007
    #[tokio::test]
    async fn all_clients_together_have_a_limit() {
        let (server, _dir) = on_loopback(false).await;
        let mut serving = Serving::new(dns(&server, ""));
        assert!((1..=CONNS).contains(&serving.all_conns));
        serving.all_conns = 1;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = listener.local_addr().unwrap();
        serving.listen(serving.clone().accept(listener));
        let ask = async |io: &mut tokio::net::TcpStream| {
            io.write_all(&framed(&query("example.com", RecordType::A)))
                .await?;
            let mut reply = vec![0; io.read_u16().await?.into()];
            io.read_exact(&mut reply).await?;
            io::Result::Ok(Message::from_vec(&reply).unwrap().metadata.response_code)
        };
        let mut first = tokio::net::TcpStream::connect(to).await.unwrap();
        assert_eq!(ask(&mut first).await.unwrap(), ResponseCode::Refused);
        for _ in 0..2 {
            let mut second = tokio::net::TcpStream::connect(to).await.unwrap();
            assert!(ask(&mut second).await.is_err());
        }
        assert_eq!(ask(&mut first).await.unwrap(), ResponseCode::Refused);
    }
}
