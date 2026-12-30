//! DNS on sockets, over a server that runs for real (rulings: M6-Q20, Q21, Q28).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use common::{create_query, dns, on_loopback, query, register};
use hickory_proto::op::{Message, ResponseCode};
use hickory_proto::rr::RecordType;
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use serde_json::json;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpSocket, TcpStream, UdpSocket};
use tokio::runtime::Handle;
use tokio::time::{Instant, sleep, timeout};
use unsu_dns::DnsServer;
use unsu_server::Permit;

/// The most anything here is waited for.
const BOUND: Duration = Duration::from_secs(20);
/// What "at once" is on a busy machine: less than any limit of time.
const AT_ONCE: Duration = Duration::from_secs(2);
/// So that lookups wait for a leader, 7 s (config.md §5.7).
const SLOW: &str = "dns_config { allow_stale = false }";

struct Running {
    dns: DnsServer,
    udp: SocketAddr,
    tcp: SocketAddr,
    _dir: TempDir,
}

/// DNS on loopback over a server that leads, with the service `web`, or else over one that never
/// has a leader.
async fn start(leads: bool, hcl: &str) -> Running {
    let (server, dir) = on_loopback(leads).await;
    if leads {
        let service = json!({"Service": "web", "Port": 80});
        let web = json!({"Node": "web-1", "Address": "10.9.0.1", "Service": service});
        register(&server, web).await;
    }
    // On all addresses, where a reply has to name its source; other tests have one address.
    let udp = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    unsu_sys::local_addresses(&udp).unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = udp.local_addr().unwrap().port();
    let on = (([127, 0, 0, 1], port).into(), tcp.local_addr().unwrap());
    Running {
        dns: DnsServer::start(vec![udp], vec![tcp], dns(&server, hcl)),
        udp: on.0,
        tcp: on.1,
        _dir: dir,
    }
}

fn web() -> Vec<u8> {
    query("web.service.consul", RecordType::A)
}

/// A name that is refused without a lookup.
fn outside() -> Vec<u8> {
    query("example.com", RecordType::A)
}

/// The code and the data of a reply to `query`.
fn read(reply: &[u8], query: &[u8]) -> (ResponseCode, Vec<String>) {
    assert_eq!(reply[..2], query[..2], "the ID");
    let m = Message::from_vec(reply).unwrap();
    let data = m.answers.iter().map(|r| r.data.to_string()).collect();
    (m.metadata.response_code, data)
}

fn found() -> (ResponseCode, Vec<String>) {
    (ResponseCode::NoError, vec!["10.9.0.1".into()])
}

fn refused() -> (ResponseCode, Vec<String>) {
    (ResponseCode::Refused, vec![])
}

fn failed() -> (ResponseCode, Vec<String>) {
    (ResponseCode::ServFail, vec![])
}

async fn over_udp(to: SocketAddr, query: &[u8]) -> (ResponseCode, Vec<String>) {
    let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    io.send_to(query, to).await.unwrap();
    let mut reply = [0; 4096];
    let received = timeout(BOUND, io.recv_from(&mut reply)).await;
    let (len, from) = received.expect("no reply").unwrap();
    assert_eq!(from, to);
    read(&reply[..len], query)
}

fn framed(query: &[u8]) -> Vec<u8> {
    let len = u16::try_from(query.len()).unwrap();
    [&len.to_be_bytes(), query].concat()
}

/// The next reply on `io`.
async fn next(io: &mut TcpStream) -> io::Result<Vec<u8>> {
    let read = async {
        let mut reply = vec![0; io.read_u16().await?.into()];
        io.read_exact(&mut reply).await?;
        Ok(reply)
    };
    timeout(BOUND, read).await.expect("no reply")
}

async fn over_tcp(io: &mut TcpStream, query: &[u8]) -> io::Result<(ResponseCode, Vec<String>)> {
    io.write_all(&framed(query)).await?;
    Ok(read(&next(io).await?, query))
}

async fn connect(to: SocketAddr) -> TcpStream {
    TcpStream::connect(to).await.unwrap()
}

// req: DNS-006, DNSS-001
#[tokio::test]
async fn udp_and_tcp_answer() {
    let s = start(true, "").await;
    assert_eq!(over_udp(s.udp, &web()).await, found());
    let mut io = connect(s.tcp).await;
    assert_eq!(over_tcp(&mut io, &web()).await.unwrap(), found());

    let two = [web(), outside()];
    let segment = two.each_ref().map(|q| framed(q)).concat();
    io.write_all(&segment).await.unwrap();
    for (query, want) in two.iter().zip([found(), refused()]) {
        assert_eq!(read(&next(&mut io).await.unwrap(), query), want);
    }

    io.set_nodelay(true).unwrap();
    for byte in framed(&web()) {
        io.write_all(&[byte]).await.unwrap();
        sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(read(&next(&mut io).await.unwrap(), &web()), found());
}

// req: DNS-006
#[tokio::test]
async fn a_socket_without_a_packet_is_no_error() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(file.reopen().unwrap())
        .finish();
    let _log = tracing::subscriber::set_default(subscriber);
    let s = start(false, "").await;
    // After each packet the socket is asked once more, and has none.
    for _ in 0..2 {
        assert_eq!(over_udp(s.udp, &outside()).await, refused());
    }
    let log = std::fs::read_to_string(file.path()).unwrap();
    assert!(!log.contains("DNS cannot receive"), "{log}");
}

// req: DNS-006
#[tokio::test]
async fn the_reply_comes_from_the_address_asked() {
    // ruling: M6-Q24
    let (server, _dir) = on_loopback(false).await;
    for (on, addresses) in [
        ("0.0.0.0:0", &["127.0.0.1", "127.0.0.2"][..]),
        ("[::]:0", &["::1", "127.0.0.1", "127.0.0.2"]),
    ] {
        let Ok(udp) = UdpSocket::bind(on).await else {
            // This host may have no IPv6.
            assert!(on.starts_with('['));
            continue;
        };
        unsu_sys::local_addresses(&udp).unwrap();
        let port = udp.local_addr().unwrap().port();
        let _dns = DnsServer::start(vec![udp], vec![], dns(&server, ""));
        for asked in addresses {
            let asked: IpAddr = asked.parse().unwrap();
            let own = if asked.is_ipv6() {
                "[::1]:0"
            } else {
                "127.0.0.3:0"
            };
            let io = UdpSocket::bind(own).await.unwrap();
            // It takes packets from this address alone.
            io.connect((asked, port)).await.unwrap();
            io.send(&outside()).await.unwrap();
            let mut got = [0; 4096];
            let received = timeout(AT_ONCE, io.recv(&mut got)).await;
            let len = received.expect("no reply").unwrap();
            assert_eq!(read(&got[..len], &outside()), refused(), "{on} {asked}");
        }
        if on.starts_with('0') {
            // To all hosts: a reply cannot come from there.
            let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            io.set_broadcast(true).unwrap();
            let all = ("127.255.255.255", port);
            io.send_to(&outside(), all).await.unwrap();
            let received = timeout(AT_ONCE, io.recv_from(&mut [0; 512])).await;
            let (_, from) = received.expect("no reply").unwrap();
            assert_eq!(from, ([127, 0, 0, 1], port).into());
        }
    }
}

// req: DNS-006, SEC-007, ARC-6
#[tokio::test]
async fn odd_packets_do_no_harm() {
    let s = start(true, "").await;
    let mut reply = web();
    reply[2] |= 0x80; // QR, RFC 1035 §4.1.1
    let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for odd in [vec![], web()[..11].to_vec(), reply.clone()] {
        io.send_to(&odd, s.udp).await.unwrap();
        // The next answer is not to the one before.
        io.send_to(&outside(), s.udp).await.unwrap();
        let mut got = [0; 4096];
        let received = timeout(BOUND, io.recv(&mut got)).await;
        let len = received.expect("no reply").unwrap();
        assert_eq!(read(&got[..len], &outside()), refused());
        let more = timeout(Duration::from_millis(50), io.recv(&mut got)).await;
        assert!(more.is_err(), "{odd:?}");
    }
    let mut long = web();
    long.resize(5000, 0);
    let got = over_udp(s.udp, &long).await;
    assert_eq!(got, (ResponseCode::FormErr, vec![]));

    let mut io = connect(s.tcp).await;
    for odd in [&web()[..11], &reply] {
        io.write_all(&framed(odd)).await.unwrap();
        assert_eq!(over_tcp(&mut io, &outside()).await.unwrap(), refused());
    }
    // A client that closes in the middle.
    io.write_all(&framed(&web())[..9]).await.unwrap();
    drop(io);
    let mut io = connect(s.tcp).await;
    assert_eq!(over_tcp(&mut io, &web()).await.unwrap(), found());
    assert_eq!(over_udp(s.udp, &web()).await, found());
}

// req: DNS-006, SEC-007
#[tokio::test]
async fn one_client_has_64_connections() {
    // ruling: M6-Q21
    let s = start(true, "").await;
    let mut open = Vec::new();
    for _ in 0..64 {
        let mut io = connect(s.tcp).await;
        assert_eq!(over_tcp(&mut io, &outside()).await.unwrap(), refused());
        open.push(io);
    }
    let mut one_more = connect(s.tcp).await;
    assert!(over_tcp(&mut one_more, &outside()).await.is_err());
    // Another client is not concerned.
    let other = TcpSocket::new_v4().unwrap();
    other.bind("127.0.0.2:0".parse().unwrap()).unwrap();
    let mut other = other.connect(s.tcp).await.unwrap();
    assert_eq!(over_tcp(&mut other, &outside()).await.unwrap(), refused());

    // A length that no query has closes, and the place is free again.
    for len in [0_u16, 4097] {
        let mut io = open.pop().unwrap();
        io.write_all(&len.to_be_bytes()).await.unwrap();
        assert!(next(&mut io).await.is_err(), "{len}");
        let again = async {
            loop {
                let mut io = connect(s.tcp).await;
                if over_tcp(&mut io, &web()).await.is_ok() {
                    return io;
                }
            }
        };
        open.push(timeout(BOUND, again).await.unwrap());
    }
}

// req: DNS-006, SEC-007, ARC-6
#[tokio::test]
async fn a_flood_leaves_tcp_working() {
    // ruling: M6-Q20
    let s = start(false, SLOW).await;
    let tasks = || Handle::current().metrics().num_alive_tasks();
    let before = tasks();
    let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for _ in 0..1000 {
        io.send_to(&web(), s.udp).await.unwrap();
    }
    let all_busy = async {
        while tasks() < before + 16 {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(BOUND, all_busy).await.unwrap();
    for _ in 0..20 {
        sleep(Duration::from_millis(5)).await;
        assert_eq!(tasks(), before + 16);
    }
    assert!(tasks() < 40, "{}", tasks());
    let asked = Instant::now();
    let mut tcp = connect(s.tcp).await;
    assert_eq!(over_tcp(&mut tcp, &outside()).await.unwrap(), refused());
    assert!(asked.elapsed() < AT_ONCE, "{:?}", asked.elapsed());
}

/// `n` connections that each wait for the answer to `query`.
async fn waiting(to: SocketAddr, query: &[u8], n: usize) -> Vec<TcpStream> {
    let mut open = Vec::new();
    for _ in 0..n {
        let mut io = connect(to).await;
        io.write_all(&framed(query)).await.unwrap();
        open.push(io);
    }
    // Paused time goes on only once nobody has anything to do.
    for _ in 0..100 {
        sleep(Duration::from_millis(1)).await;
    }
    open
}

// req: DNS-006, SEC-007
#[tokio::test(start_paused = true)]
async fn tcp_has_16_lookups_at_a_time() {
    // ruling: M6-Q20
    let s = start(false, SLOW).await;
    for (lookups, waits) in [(15, false), (16, true)] {
        let mut open = waiting(s.tcp, &web(), lookups).await;
        let mut io = connect(s.tcp).await;
        let asked = Instant::now();
        assert_eq!(over_tcp(&mut io, &outside()).await.unwrap(), refused());
        let took = asked.elapsed();
        assert_eq!(took > Duration::from_secs(5), waits, "{lookups}: {took:?}");
        for io in &mut open {
            assert_eq!(read(&next(io).await.unwrap(), &web()), failed());
        }
    }
}

// req: DNS-006, SEC-007
#[tokio::test]
async fn large_lookups_leave_half_of_the_places() {
    // ruling: M6-Q20
    let (server, _dir) = on_loopback(true).await;
    let service = json!({"Service": "large", "Tags": ["x".repeat(100_000)]});
    let body = json!({"Node": "n", "Address": "10.9.0.1", "Service": service});
    register(&server, body).await;
    let query_of_large = json!({"Name": "q", "Service": {"Service": "large"}});
    create_query(&server, query_of_large).await;
    let web = json!({"Node": "small", "Address": "10.9.0.1", "Service": {"Service": "web"}});
    register(&server, web).await;
    // The `Regexp` is long work, whatever it finds.
    let template = json!({"Type": "name_prefix_match", "Regexp": "^re-([a-z]+)$"});
    let by_regexp =
        json!({"Name": "re-", "Service": {"Service": "${match(1)}"}, "Template": template});
    create_query(&server, by_regexp).await;
    // So many are read only once there is a permit.
    for i in 0..1000 {
        let service = json!({"Service": "many", "ID": format!("many-{i}")});
        let body = json!({"Node": "n", "Address": "10.9.0.1", "Service": service});
        register(&server, body).await;
    }
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (to_udp, to_tcp) = (udp.local_addr().unwrap(), tcp.local_addr().unwrap());
    let _dns = DnsServer::start(vec![udp], vec![tcp], dns(&server, ""));
    let node = query("small.node.consul", RecordType::A);
    let names = [
        "large.service.consul",
        "q.query.consul",
        "many.service.consul",
        "re-web.query.consul",
    ];
    let large = names.map(|name| query(name, RecordType::A));
    for large in &large {
        assert_eq!(over_udp(to_udp, large).await, found());
    }
    // As long reads of the API do.
    let mut permits = Vec::new();
    for _ in 0..4 {
        permits.push(Permit::acquire(true).await);
    }
    tokio::time::pause();

    let limit = Duration::from_secs(10);
    for large in &large {
        let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let start = Instant::now();
        for _ in 0..8 {
            io.send_to(large, to_udp).await.unwrap();
        }
        // Those over TCP have places of their own.
        let mut open = waiting(to_tcp, large, 8).await;
        let asked = Instant::now();
        // More than there are places: while their refusals wait, they hold none.
        let mut too_many = waiting(to_tcp, large, 20).await;
        let mut tcp = connect(to_tcp).await;
        for (query, want) in [(&node, found()), (&outside(), refused())] {
            assert_eq!(over_udp(to_udp, query).await, want);
            assert_eq!(over_tcp(&mut tcp, query).await.unwrap(), want);
        }
        assert_eq!(over_udp(to_udp, large).await, failed());
        let at_once = asked.elapsed();
        assert!(at_once < Duration::from_millis(900), "{at_once:?}");
        for io in &mut too_many {
            assert_eq!(read(&next(io).await.unwrap(), large), failed());
        }
        let took = asked.elapsed();
        assert!(took >= Duration::from_secs(1) && took < AT_ONCE, "{took:?}");
        // The first 8 of each still wait, those over TCP beside those over UDP.
        for io in &open {
            let got = io.try_read(&mut [0; 2]);
            assert_eq!(got.unwrap_err().kind(), io::ErrorKind::WouldBlock);
        }

        // Half of the clients go. The others have their answer after 10 s, and the places are free.
        open.truncate(4);
        for _ in 0..8 {
            let mut got = [0; 512];
            let len = io.recv(&mut got).await.unwrap();
            assert_eq!(read(&got[..len], large), failed());
        }
        for io in &mut open {
            assert_eq!(read(&next(io).await.unwrap(), large), failed());
        }
        let took = start.elapsed();
        assert!(
            took >= limit * 9 / 10 && took <= limit * 11 / 10,
            "{took:?}"
        );
    }

    // ruling: M6-Q20: the names of addresses take none, so more than 8 wait until they are read for
    // the first time.
    let reverse = query("1.0.9.10.in-addr.arpa", RecordType::PTR);
    let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for _ in 0..12 {
        io.send_to(&reverse, to_udp).await.unwrap();
    }
    let mut got = [0; 512];
    assert!(timeout(AT_ONCE, io.recv(&mut got)).await.is_err());
    drop(permits);
    for _ in 0..12 {
        let len = io.recv(&mut got).await.unwrap();
        let name = vec!["n.node.unsu-ref.consul.".to_owned()];
        assert_eq!(read(&got[..len], &reverse), (ResponseCode::NoError, name));
    }

    let mut io = connect(to_tcp).await;
    for large in &large {
        assert_eq!(over_udp(to_udp, large).await, found());
        assert_eq!(over_tcp(&mut io, large).await.unwrap(), found());
    }
}

// req: DNS-006, SEC-007
#[tokio::test]
async fn the_stop_ends_the_wait_of_a_refusal() {
    // ruling: M6-Q20, M6-Q28
    let (server, _dir) = on_loopback(true).await;
    let service = json!({"Service": "large", "Tags": ["x".repeat(100_000)]});
    let body = json!({"Node": "n", "Address": "10.9.0.1", "Service": service});
    register(&server, body).await;
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let to = tcp.local_addr().unwrap();
    let dns = DnsServer::start(vec![], vec![tcp], dns(&server, ""));
    let mut permits = Vec::new();
    for _ in 0..4 {
        permits.push(Permit::acquire(true).await);
    }
    tokio::time::pause();
    let large = query("large.service.consul", RecordType::A);
    let _open = waiting(to, &large, 8).await;
    let mut ninth = waiting(to, &large, 1).await.remove(0);
    let stop = Instant::now();
    let _stopping = tokio::spawn(dns.shutdown());
    let reply = next(&mut ninth).await;
    assert_eq!(read(&reply.unwrap(), &large), failed());
    assert!(
        stop.elapsed() < Duration::from_millis(500),
        "{:?}",
        stop.elapsed()
    );
}

// req: DNS-006, SEC-007
#[tokio::test]
async fn sockets_that_nobody_asks_hold_no_place() {
    let (server, _dir) = on_loopback(false).await;
    let mut udp = Vec::new();
    for _ in 0..20 {
        udp.push(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    }
    let to: Vec<_> = udp.iter().map(|u| u.local_addr().unwrap()).collect();
    let _dns = DnsServer::start(udp, vec![], dns(&server, ""));
    // The last first: an earlier one would give its place on.
    for to in to.into_iter().rev() {
        assert_eq!(over_udp(to, &outside()).await, refused());
    }
}

// req: DNS-006, ARC-6
#[tokio::test]
async fn an_error_of_a_socket_does_not_end_it() {
    let (server, _dir) = on_loopback(false).await;
    // A packet to a port that is closed comes back as an error of the socket.
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let at = client.local_addr().unwrap();
    drop(client);
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    udp.connect(at).await.unwrap();
    udp.send(b"x").await.unwrap();
    let error = async {
        while udp.take_error().unwrap().is_none() {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(BOUND, error).await.unwrap();
    udp.send(b"x").await.unwrap();
    let client = UdpSocket::bind(at).await.unwrap();
    client.connect(udp.local_addr().unwrap()).await.unwrap();

    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let to = tcp.local_addr().unwrap();
    let _dns = DnsServer::start(vec![udp], vec![tcp], dns(&server, ""));
    client.send(&outside()).await.unwrap();
    let mut got = [0; 512];
    let received = timeout(BOUND, client.recv(&mut got)).await;
    let len = received.expect("no reply").unwrap();
    assert_eq!(read(&got[..len], &outside()), refused());

    // No file is left for a connection.
    let io = TcpSocket::new_v4().unwrap();
    let nofile = Resource::RLIMIT_NOFILE;
    let (soft, hard) = getrlimit(nofile).unwrap();
    setrlimit(nofile, 0, hard).unwrap();
    let mut io = io.connect(to).await.unwrap();
    sleep(Duration::from_millis(50)).await;
    setrlimit(nofile, soft, hard).unwrap();
    assert_eq!(over_tcp(&mut io, &outside()).await.unwrap(), refused());
}

// req: DNS-006
#[tokio::test]
async fn stops() {
    // ruling: M6-Q28
    for is_busy in [false, true] {
        let s = start(false, SLOW).await;
        let mut idle = connect(s.tcp).await;
        assert_eq!(over_tcp(&mut idle, &outside()).await.unwrap(), refused());
        let mut busy = connect(s.tcp).await;
        let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        if is_busy {
            let tasks = || Handle::current().metrics().num_alive_tasks();
            let before = tasks();
            io.send_to(&web(), s.udp).await.unwrap();
            busy.write_all(&framed(&web())).await.unwrap();
            while tasks() < before + 1 {
                sleep(Duration::from_millis(1)).await;
            }
            sleep(Duration::from_millis(50)).await;
        }
        let at = Instant::now();
        s.dns.shutdown().await;
        let took = at.elapsed();
        let grace = Duration::from_secs(1);
        assert_eq!(took >= grace, is_busy, "{took:?}");
        assert!(took < grace + Duration::from_millis(500), "{took:?}");
        assert!(next(&mut idle).await.is_err());
        assert!(next(&mut busy).await.is_err());
        UdpSocket::bind(s.udp).await.unwrap();
        TcpListener::bind(s.tcp).await.unwrap();
    }
}
