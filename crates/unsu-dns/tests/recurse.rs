//! Names of others, over a server and recursors on loopback (dns.md §19; rulings: REC-Q2 to Q13).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use common::recording::{canon, load_m6};
use common::recursor::{self, Recursor, SHORT, open_files, recursors};
use common::{client, dns, on_loopback, query, register, support};
use hickory_proto::op::{Edns, Message, ResponseCode};
use hickory_proto::rr::rdata::opt::EdnsOption;
use hickory_proto::rr::{DNSClass, Record, RecordType};
use kiyome_core::Env;
use nix::sys::resource::{Resource, getrlimit};
use serde_json::json;
use tempfile::{NamedTempFile, TempDir};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::runtime::Handle;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};
use tracing::subscriber::DefaultGuard;
use unsu_dns::{Dns, DnsServer};
use unsu_server::Server;

/// The most anything here is waited for.
const BOUND: Duration = Duration::from_secs(20);

/// A server that leads, with the node `web-1`.
async fn server() -> (Server, TempDir) {
    let (server, dir) = on_loopback(true).await;
    let web = json!({"Node": "web-1", "Address": "10.9.0.1"});
    register(&server, web).await;
    (server, dir)
}

/// A node, with a service of its name that has no address of its own.
async fn node(server: &Server, name: &str, address: &str) {
    let service = json!({"Service": name, "Port": 80});
    let body = json!({"Node": name, "Address": address, "Service": service});
    register(server, body).await;
}

/// `dns` on a port of its own, for UDP and TCP.
async fn listen(dns: Dns) -> (DnsServer, SocketAddr, SocketAddr) {
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let on = (udp.local_addr().unwrap(), tcp.local_addr().unwrap());
    (DnsServer::start(vec![udp], vec![tcp], dns), on.0, on.1)
}

async fn over_udp(to: SocketAddr, query: &[u8]) -> Message {
    let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    io.send_to(query, to).await.unwrap();
    receive(&io).await
}

async fn receive(io: &UdpSocket) -> Message {
    let mut reply = [0; 4096];
    let len = timeout(BOUND, io.recv(&mut reply)).await;
    Message::from_vec(&reply[..len.expect("no reply").unwrap()]).unwrap()
}

/// A connection that waits for the answer to `query`.
async fn waiting(to: SocketAddr, query: &[u8]) -> TcpStream {
    let mut io = TcpStream::connect(to).await.unwrap();
    let len = u16::try_from(query.len()).unwrap();
    let framed = [&len.to_be_bytes(), query].concat();
    io.write_all(&framed).await.unwrap();
    io
}

async fn next(io: &mut TcpStream) -> Message {
    let read = async {
        let mut reply = vec![0; io.read_u16().await.unwrap().into()];
        io.read_exact(&mut reply).await.unwrap();
        Message::from_vec(&reply).unwrap()
    };
    timeout(BOUND, read).await.expect("no reply")
}

async fn over_tcp(to: SocketAddr, query: &[u8]) -> Message {
    next(&mut waiting(to, query).await).await
}

fn a(name: &str) -> Vec<u8> {
    query(name, RecordType::A)
}

/// Code and data.
fn data(m: &Message) -> (ResponseCode, Vec<String>) {
    let data = m.answers.iter().map(|r| r.data.to_string()).collect();
    (m.metadata.response_code, data)
}

fn found(ip: &str) -> (ResponseCode, Vec<String>) {
    (ResponseCode::NoError, vec![ip.into()])
}

/// All recursors have failed, or were not asked (dns.md §19).
fn assert_failed(m: &Message) {
    let flags = (m.metadata.authoritative, m.metadata.recursion_available);
    assert_eq!(data(m), (ResponseCode::ServFail, vec![]));
    assert_eq!(flags, (false, true), "AA, RA");
    assert_eq!(m.all_sections().count(), 0);
}

// req: DNSS-003
#[tokio::test]
async fn the_next_is_asked_after_a_failure() {
    let (server, _dir) = server().await;
    let (one, two) = (Recursor::start(1).await, Recursor::start(2).await);
    let time = format!("recursor_timeout = \"{SHORT:?}\"");
    let (_dns, udp, tcp) = listen(dns(&server, &recursors(&[one.addr, two.addr], &time))).await;
    // dns.md §19
    for (does, want) in [
        ("ok", found("10.60.0.1")),
        ("1servfail", found("10.60.0.2")),
        ("1refused", found("10.60.0.2")),
        ("1notimp", found("10.60.0.2")),
        ("1formerr", found("10.60.0.2")),
        ("1slow", found("10.60.0.2")),
        ("1nx", (ResponseCode::NXDomain, vec![])),
        ("1empty", (ResponseCode::NoError, vec![])),
    ] {
        for is_tcp in [false, true] {
            let query = a(&format!("{does}.next.test"));
            let start = Instant::now();
            let m = if is_tcp {
                over_tcp(tcp, &query).await
            } else {
                over_udp(udp, &query).await
            };
            assert_eq!(data(&m), want, "{does}");
            let took = start.elapsed();
            assert_eq!(took >= SHORT, does == "1slow", "{does}: {took:?}");
            assert_eq!(one.got().last().unwrap().tcp, is_tcp);
            // From the first again each time.
            assert_eq!(
                one.got().last().unwrap().name(),
                format!("{does}.next.test.")
            );
        }
    }
    let start = Instant::now();
    assert_failed(&over_udp(udp, &a("slow.next.test")).await);
    assert!(start.elapsed() >= 2 * SHORT, "{:?}", start.elapsed());
    assert_failed(&over_udp(udp, &a("servfail.next.test")).await);
    // TC goes to the client, which asks over TCP.
    let cut = over_udp(udp, &a("tc.next.test")).await;
    assert!(cut.metadata.truncation && cut.answers.is_empty());
    let whole = over_tcp(tcp, &a("tc.next.test")).await;
    assert_eq!(data(&whole), found("10.60.0.1"));

    // Nobody listens there.
    let closed = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = closed.local_addr().unwrap();
    drop(closed);
    let dns = dns(&server, &recursors(&[addr, two.addr], ""));
    for is_tcp in [false, true] {
        let start = Instant::now();
        let query = a("ok.closed.test");
        let reply = dns.answer(&query, common::client(), is_tcp).await;
        let m = Message::from_vec(&reply.unwrap()).unwrap();
        assert_eq!(data(&m), found("10.60.0.2"));
        // dns.md §19.3
        let took = start.elapsed();
        assert!(took < Duration::from_millis(100), "{took:?}");
    }
}

// req: DNSS-003
#[tokio::test]
async fn what_unsu_knows_goes_to_nobody() {
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    let hcl = "alt_domain = \"alt.test\"\n".to_owned() + &recursors(&[one.addr], "");
    let dns = dns(&server, &hcl);
    let nx = ResponseCode::NXDomain;
    // ruling: REC-Q2
    for (name, kind, code, goes_out) in [
        (
            "web-1.node.consul",
            RecordType::A,
            ResponseCode::NoError,
            false,
        ),
        ("nosuch.node.consul", RecordType::A, nx, false),
        ("nosuch.node.alt.test", RecordType::A, nx, false),
        (
            "nosuch.consul",
            RecordType::SOA,
            ResponseCode::NoError,
            false,
        ),
        (
            "1.0.9.10.in-addr.arpa",
            RecordType::PTR,
            ResponseCode::NoError,
            false,
        ),
        (
            "9.9.9.9.in-addr.arpa",
            RecordType::PTR,
            ResponseCode::NoError,
            true,
        ),
        (
            "9.10.in-addr.arpa",
            RecordType::SOA,
            ResponseCode::NoError,
            true,
        ),
        ("ok.test", RecordType::A, ResponseCode::NoError, true),
    ] {
        let before = one.got().len();
        let m = common::ask(&dns, name, kind).await;
        assert_eq!(m.metadata.response_code, code, "{name}");
        // dns.md §19: in every reply but those to bad packets
        assert!(m.metadata.recursion_available, "{name}");
        assert_eq!(one.got().len() - before, usize::from(goes_out), "{name}");
    }
}

// req: DNSS-003, DNS-006
#[tokio::test]
async fn waiting_for_a_recursor_holds_no_lookup() {
    // ruling: REC-Q3
    open_files(4096);
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    let (_dns, udp, tcp) = listen(dns(&server, &recursors(&[one.addr], ""))).await;
    let slow = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut open = Vec::new();
    for i in 0..40 {
        // Also those who wait for the address behind a host name.
        let query = if i % 2 == 0 {
            a(&format!("slow.n{i}.test"))
        } else {
            node(&server, &format!("h-{i}"), &format!("slow.h{i}.test")).await;
            a(&format!("h-{i}.node.consul"))
        };
        slow.send_to(&query, udp).await.unwrap();
        open.push(waiting(tcp, &query).await);
    }
    let all = async {
        while one.got().len() < 80 {
            sleep(Duration::from_millis(1)).await;
        }
    };
    // Before the first of them has waited long enough.
    timeout(Duration::from_secs(1), all).await.unwrap();
    let start = Instant::now();
    let web = a("web-1.node.consul");
    assert_eq!(data(&over_udp(udp, &web).await), found("10.9.0.1"));
    assert_eq!(data(&over_tcp(tcp, &web).await), found("10.9.0.1"));
    let took = start.elapsed();
    assert!(took < Duration::from_millis(200), "{took:?}");
    assert_failed(&receive(&slow).await);
}

/// What this thread logs from now on.
fn log() -> (NamedTempFile, DefaultGuard) {
    let file = NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(file.reopen().unwrap())
        .finish();
    (file, tracing::subscriber::set_default(subscriber))
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn without_a_place_there_is_servfail() {
    // The places are taken for so long.
    const TAKEN: Duration = Duration::from_secs(10);
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    // ruling: REC-Q3: 4 places, 2 for one client.
    let (soft, _) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
    open_files(128);
    let time = format!("recursor_timeout = \"{TAKEN:?}\"");
    let dns = dns(&server, &recursors(&[one.addr], &time));
    open_files(soft);
    let (_dns, udp, tcp) = listen(dns).await;
    let slow = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut open = Vec::new();
    let start = Instant::now();
    for i in 0..2 {
        let query = a(&format!("slow.n{i}.test"));
        slow.send_to(&query, udp).await.unwrap();
        open.push(waiting(tcp, &query).await);
    }
    let both = async {
        while one.got().len() < 4 {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(BOUND, both).await.unwrap();
    let ok = a("ok.test");
    let (file, _log) = log();
    let asked = Instant::now();
    assert_failed(&over_udp(udp, &ok).await);
    // ruling: M6-Q21: over TCP a second later, over UDP not.
    let second = Duration::from_secs(1);
    let took = asked.elapsed();
    assert!(took < second, "{took:?}");
    let asked = Instant::now();
    assert_failed(&over_tcp(tcp, &ok).await);
    assert!(asked.elapsed() >= second, "{:?}", asked.elapsed());
    let log = std::fs::read_to_string(file.path()).unwrap();
    let named = log.matches("too many queries wait for recursors");
    assert_eq!(named.count(), 2, "{log}");
    // Another client has the other half.
    let other = UdpSocket::bind("127.0.0.2:0").await.unwrap();
    other.send_to(&ok, udp).await.unwrap();
    assert_eq!(data(&receive(&other).await), found("10.60.0.1"));
    // So nothing above waited for a place either.
    assert!(start.elapsed() < TAKEN, "{:?}", start.elapsed());
    for io in &mut open {
        assert_failed(&receive(&slow).await);
        assert_failed(&next(io).await);
    }
    assert_eq!(data(&over_udp(udp, &ok).await), found("10.60.0.1"));
    assert_eq!(data(&over_tcp(tcp, &ok).await), found("10.60.0.1"));
}

/// The next query of `io`, and who sent it.
async fn got(io: &UdpSocket) -> (Vec<u8>, SocketAddr) {
    let mut packet = [0; 4096];
    let got = timeout(BOUND, io.recv_from(&mut packet)).await;
    let (len, from) = got.expect("no query").unwrap();
    (packet[..len].to_vec(), from)
}

/// The answer to `query` with `ip`.
fn answer(query: &[u8], ip: [u8; 4]) -> Vec<u8> {
    let head = [&query[..2], &[0x81, 0x80, 0, 1, 0, 1, 0, 0, 0, 0]].concat();
    // RFC 1035 §4.1.3
    let record = [0xc0, 0x0c, 0, 1, 0, 1, 0, 0, 0, 77, 0, 4];
    [&head, &query[12..], &record, &ip].concat()
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn a_forged_answer_is_not_waited_out() {
    // ruling: REC-Q5
    let (server, _dir) = server().await;
    let recursor = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let hcl = recursors(&[recursor.local_addr().unwrap()], "");
    let (_dns, udp, _) = listen(dns(&server, &hcl)).await;
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.send_to(&a("ok.test"), udp).await.unwrap();
    let (query, from) = got(&recursor).await;
    let forged = answer(&query, [10, 66, 6, 6]);
    let elsewhere = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    // The system refuses it, as the socket of unsu has one peer.
    let _ = elsewhere.send_to(&forged, from).await;
    for i in 0..10 {
        let mut wrong = forged.clone();
        match i {
            // Not a reply; another ID; another name; cut short.
            0 => wrong[2] = 1,
            1..=5 => wrong[1] ^= 1 << i,
            6..=8 => wrong[13] ^= 1,
            _ => wrong.truncate(11),
        }
        recursor.send_to(&wrong, from).await.unwrap();
    }
    recursor
        .send_to(&answer(&query, [10, 60, 0, 1]), from)
        .await
        .unwrap();
    assert_eq!(data(&receive(&client).await), found("10.60.0.1"));
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn over_tcp_the_first_message_counts() {
    let (server, _dir) = server().await;
    let bad = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let two = Recursor::start(2).await;
    let list = [bad.local_addr().unwrap(), two.addr];
    let dns = dns(&server, &recursors(&list, ""));
    let _bad = tokio::spawn(async move {
        let mut io = bad.accept().await.unwrap().0;
        // Empty ones, without an end.
        while io.write_all(&[0; 512]).await.is_ok() {}
    });
    let start = Instant::now();
    let m = common::data(&dns, "ok.test", RecordType::A).await;
    assert_eq!(m, found("10.60.0.2"));
    let took = start.elapsed();
    assert!(took < Duration::from_secs(1), "{took:?}");
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn ports_and_ids_differ() {
    // ruling: REC-Q5
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    let config = support::config(Path::new("/unused"), "", &recursors(&[one.addr], ""));
    let dns = Dns::new(server, config, Env::system().unwrap()).unwrap();
    for _ in 0..50 {
        let reply = dns.answer(&a("ok.test"), common::client(), false).await;
        let m = Message::from_vec(&reply.unwrap()).unwrap();
        assert_eq!((m.metadata.id, data(&m)), (0x1234, found("10.60.0.1")));
    }
    let got = one.got();
    let count = |of: &mut Vec<u16>| {
        of.sort_unstable();
        of.dedup();
        of.len()
    };
    let mut ports: Vec<_> = got.iter().map(|g| g.from.port()).collect();
    let mut ids: Vec<_> = got.iter().map(|g| g.query.metadata.id).collect();
    assert_eq!(got.len(), 50);
    assert!(count(&mut ports) > 40, "{ports:?}");
    assert!(count(&mut ids) > 45, "{ids:?}");
}

/// The tasks go back to `before`: nothing goes round any more.
async fn calm(before: usize) {
    let calm = async {
        while Handle::current().metrics().num_alive_tasks() > before {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(BOUND, calm).await.expect("it goes on");
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn a_loop_ends() {
    // ruling: REC-Q6: also if the resolver asks once more after a failure.
    let (server, _dir) = server().await;
    let mut sockets = Vec::new();
    for _ in 0..2 {
        sockets.push(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    }
    let to: Vec<_> = sockets.iter().map(|s| s.local_addr().unwrap()).collect();
    let time = format!("recursor_timeout = \"{SHORT:?}\"");
    let (_dns, udp, _) = listen(dns(&server, &recursors(&to, &time))).await;
    let (count, mut counted) = tokio::sync::mpsc::unbounded_channel();
    let mut forwarders = JoinSet::new();
    for (i, socket) in sockets.into_iter().enumerate() {
        let count = count.clone();
        forwarders.spawn(async move {
            let mut asked = JoinSet::new();
            loop {
                let (mut query, _) = got(&socket).await;
                count.send(()).unwrap();
                if i == 1 {
                    query[12..].make_ascii_uppercase();
                }
                // As a resolver does: a socket and an ID of its own, and no answer in time.
                query[0] ^= 0xff;
                asked.spawn(async move {
                    over_udp(udp, &query).await;
                    over_udp(udp, &query).await
                });
            }
        });
    }
    let start = Instant::now();
    assert_failed(&over_udp(udp, &a("ok.test")).await);
    let took = start.elapsed();
    assert!(took >= 2 * SHORT && took < 4 * SHORT, "{took:?}");
    // What would go on does so meanwhile.
    sleep(3 * SHORT).await;
    let mut packets = 0;
    while counted.try_recv().is_ok() {
        packets += 1;
    }
    // One for each recursor.
    assert_eq!(packets, 2);
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn an_agent_that_asks_itself_ends() {
    // A second round of it would take as long again.
    const ROUND: Duration = Duration::from_secs(4);
    // ruling: REC-Q6: another address of the host, which the start cannot know.
    let (server, _dir) = server().await;
    let (udp, tcp) = recursor::both("0.0.0.0").await;
    unsu_sys::local_addresses(&udp).unwrap();
    let port = udp.local_addr().unwrap().port();
    let time = format!("recursor_timeout = \"{ROUND:?}\"");
    let hcl = recursors(&[([127, 0, 0, 2], port).into()], &time);
    let _dns = DnsServer::start(vec![udp], vec![tcp], dns(&server, &hcl));
    let to = SocketAddr::from(([127, 0, 0, 1], port));
    let before = Handle::current().metrics().num_alive_tasks();
    for is_tcp in [false, true] {
        let start = Instant::now();
        let m = if is_tcp {
            over_tcp(to, &a("ok.test")).await
        } else {
            over_udp(to, &a("ok.test")).await
        };
        assert_failed(&m);
        let took = start.elapsed();
        assert!(took >= ROUND && took < 2 * ROUND, "{took:?}");
        calm(before).await;
    }
    let node = over_udp(to, &a("web-1.node.consul")).await;
    assert_eq!(data(&node), found("10.9.0.1"));
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn equal_questions_share_a_search() {
    // ruling: REC-Q6
    let (server, _dir) = server().await;
    let recursor = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let hcl = recursors(&[recursor.local_addr().unwrap()], "");
    let (_dns, udp, _) = listen(dns(&server, &hcl)).await;
    let names = ["ok.test", "OK.test", "ok.TEST", "oK.tesT", "Ok.Test"];
    let mut clients = Vec::new();
    for (i, name) in (1..).zip(names) {
        let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut query = a(name);
        query[1] = i;
        io.send_to(&query, udp).await.unwrap();
        clients.push((io, i, name));
    }
    // Asked after them and with more to do: they all wait by now.
    over_udp(udp, &a("web-1.node.consul")).await;
    let (query, from) = got(&recursor).await;
    let reply = answer(&query, [10, 60, 0, 1]);
    recursor.send_to(&reply, from).await.unwrap();
    for (io, i, name) in clients {
        let m = receive(&io).await;
        assert_eq!(data(&m), found("10.60.0.1"));
        assert_eq!(m.metadata.id, 0x1200 | u16::from(i));
        let asked = m.queries[0].name.to_string();
        assert_eq!(asked, format!("{name}."));
    }
    let more = recursor.try_recv(&mut [0; 512]);
    assert_eq!(more.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn strangers_get_no_recursion() {
    // ruling: REC-Q13
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    let hcl = recursors(&[one.addr], "");
    let stranger = "203.0.113.9:4000".parse().unwrap();
    for (hcl, names) in [
        (
            hcl.clone(),
            [("ok.test", false), ("9.9.9.9.in-addr.arpa", false)],
        ),
        (
            hcl + "compat_mode = true",
            [("ok.test", true), ("9.9.9.9.in-addr.arpa", true)],
        ),
    ] {
        let dns = dns(&server, &hcl);
        for (name, may) in names {
            let reply = dns.answer(&a(name), stranger, false).await.unwrap();
            let m = Message::from_vec(&reply).unwrap();
            let code = match (may, name) {
                (true, _) => ResponseCode::NoError,
                (false, "ok.test") => ResponseCode::Refused,
                (false, _) => ResponseCode::NXDomain,
            };
            let got = (m.metadata.response_code, m.metadata.recursion_available);
            assert_eq!(got, (code, may), "{name}");
            assert_eq!(one.got().is_empty(), !may, "{name}");
        }
    }
}

// req: DNSS-003, DNS-004
#[tokio::test]
async fn bad_packets_have_no_ra() {
    let (server, _dir) = on_loopback(true).await;
    let one = Recursor::start(1).await;
    let dns = dns(&server, &recursors(&[one.addr], ""));
    let header = |flags, questions| [0x12, 0x34, flags, 0, 0, questions, 0, 0, 0, 0, 0, 0];
    // dns.md §19
    for tcp in [false, true] {
        for (packet, code) in [
            (header(1, 0).to_vec(), ResponseCode::FormErr),
            (
                [&header(1, 1)[..], b"\x03web"].concat(),
                ResponseCode::FormErr,
            ),
            (header(0x29, 1).to_vec(), ResponseCode::NotImp),
            (header(1, 1).to_vec(), ResponseCode::Refused),
        ] {
            let reply = dns.answer(&packet, client(), tcp).await.unwrap();
            let m = Message::from_vec(&reply).unwrap();
            let got = (m.metadata.response_code, m.metadata.recursion_available);
            assert_eq!(got, (code, false));
        }
    }
    // Every other answer has it, also one that finds nothing.
    let nothing = dns.answer(&a("none.node.consul"), client(), false).await;
    let m = Message::from_vec(&nothing.unwrap()).unwrap();
    assert!(m.metadata.recursion_available);
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn what_a_recursor_gets() {
    // dns.md §19.1, but for the options, the largest size, transfers and classes (ruling: REC-Q7).
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    let dns = dns(&server, &recursors(&[one.addr], ""));
    for (kind, class, rd, cd, size, dnssec_ok, want) in [
        (
            65280,
            DNSClass::IN,
            false,
            true,
            Some(1232),
            true,
            Some(Some(1232)),
        ),
        (1, DNSClass::IN, true, false, None, false, Some(None)),
        (
            28,
            DNSClass::IN,
            true,
            false,
            Some(9000),
            false,
            Some(Some(4096)),
        ),
        // AXFR and IXFR.
        (252, DNSClass::IN, true, false, None, false, None),
        (251, DNSClass::IN, true, false, None, false, None),
        (1, DNSClass::CH, true, false, None, false, None),
    ] {
        let kind = RecordType::from(kind);
        let mut m = Message::from_vec(&query("oK.Test", kind)).unwrap();
        m.metadata.recursion_desired = rd;
        m.metadata.checking_disabled = cd;
        m.queries[0].set_query_class(class);
        m.edns = size.map(|size| {
            let mut edns = Edns::new();
            edns.set_max_payload(size).set_dnssec_ok(dnssec_ok);
            // RFC 7873: a cookie.
            edns.options_mut()
                .insert(EdnsOption::Unknown(10, vec![7; 8]));
            edns
        });
        let before = one.got().len();
        let packet = m.to_vec().unwrap();
        let reply = dns.answer(&packet, common::client(), false).await;
        let code = Message::from_vec(&reply.unwrap())
            .unwrap()
            .metadata
            .response_code;
        let got = one.got().split_off(before);
        let Some(size) = want else {
            assert_eq!(
                (code, got.len()),
                (ResponseCode::Refused, 0),
                "{kind} {class}"
            );
            continue;
        };
        assert_eq!((code, got.len()), (ResponseCode::NoError, 1), "{kind}");
        let q = &got[0].query;
        assert_eq!(got[0].name(), "oK.Test.");
        assert_eq!((q.queries.len(), q.queries[0].query_type), (1, kind));
        let flags = (q.metadata.recursion_desired, q.metadata.checking_disabled);
        assert_eq!(flags, (rd, cd), "{kind}");
        let edns = q.edns.as_ref();
        assert_eq!(edns.map(Edns::max_payload), size, "{kind}");
        if let Some(edns) = edns {
            assert_eq!(edns.flags().dnssec_ok, dnssec_ok, "{kind}");
            assert!(edns.options().as_ref().is_empty(), "{kind}");
        }
    }
}

// req: DNSS-003
#[tokio::test]
async fn random_asks_both() {
    let (server, _dir) = server().await;
    let (one, two) = (Recursor::start(1).await, Recursor::start(2).await);
    let list = [one.addr, two.addr];
    let dns = dns(&server, &recursors(&list, "recursor_strategy = \"random\""));
    for _ in 0..40 {
        common::data(&dns, "ok.test", RecordType::A).await;
    }
    let got = [one.got().len(), two.got().len()];
    assert!(got[0] > 0 && got[1] > 0 && got[0] + got[1] == 40, "{got:?}");
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn the_log_has_no_names() {
    // ruling: REC-Q12
    let (file, _log) = log();
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    let time = "recursor_timeout = \"50ms\"";
    let dns = dns(&server, &recursors(&[one.addr], time));
    for name in ["slow.secret.test", "slow.b.secret.test"] {
        common::data(&dns, name, RecordType::A).await;
    }
    // Each recursor has its line, also one that answers with a failure.
    let two = Recursor::start(2).await;
    let list = [two.addr, one.addr];
    let dns = common::dns(&server, &recursors(&list, time));
    for name in ["refused.secret.test", "servfail.secret.test"] {
        common::data(&dns, name, RecordType::A).await;
    }
    let log = std::fs::read_to_string(file.path()).unwrap();
    let (debug, above): (Vec<_>, Vec<_>) = log.lines().partition(|l| l.contains(" DEBUG "));
    assert!(!above.iter().any(|l| l.contains("secret")), "{above:?}");
    let named = debug.iter().filter(|l| l.contains("secret"));
    assert_eq!(named.count(), 2 + 2 * 2, "{debug:?}");
    // Once a minute.
    let warned: Vec<_> = above.iter().filter(|l| l.contains("recursor ")).collect();
    let texts = [
        format!("recursor {} did not answer: nothing within 50ms", one.addr),
        format!("recursor {} answered: Query Refused", two.addr),
        format!("recursor {} answered: Query Refused", one.addr),
    ];
    assert_eq!(warned.len(), 3, "{above:?}");
    for (line, text) in warned.iter().zip(texts) {
        assert!(line.contains(" WARN ") && line.contains(&text), "{line}");
    }
}

// req: DNSS-003, DNS-006
#[tokio::test]
async fn a_stop_does_not_wait_for_recursors() {
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    let hcl = recursors(&[one.addr], "recursor_timeout = \"9s\"");
    let (dns, udp, _) = listen(dns(&server, &hcl)).await;
    let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    for _ in 0..10 {
        // Equal ones wait too.
        for name in ["slow.a.test", "slow.b.test"] {
            io.send_to(&a(name), udp).await.unwrap();
        }
    }
    let asked = async {
        while one.got().len() < 2 {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(BOUND, asked).await.unwrap();
    let start = Instant::now();
    dns.shutdown().await;
    let took = start.elapsed();
    assert!(took < Duration::from_secs(2), "{took:?}");
}

/// The records of a section in their order: owner, TTL and data.
fn records(of: &[Record]) -> Vec<String> {
    let line = |r: &Record| format!("{} {} {}", r.name, r.ttl, r.data);
    of.iter().map(line).collect()
}

const HOSTS: &str = "
    node_ttl = \"5s\"
    service_ttl = { \"*\" = \"10s\" }
";

// req: DNSS-003, DNS-003
#[tokio::test]
async fn host_names_are_followed() {
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    for does in ["ok", "alias", "nx", "full", "long"] {
        node(&server, does, &format!("{does}.host.test")).await;
    }
    node(&server, "ours", "web-1.node.consul").await;
    let ttl = json!({"Name": "pq", "Service": {"Service": "alias"}, "DNS": {"TTL": "20s"}});
    common::create_query(&server, ttl).await;
    let dns = dns(&server, &recursors(&[one.addr], HOSTS));
    let ask = async |name: &str, kind, tcp| {
        let before = one.got().len();
        let reply = dns.answer(&query(name, kind), common::client(), tcp).await;
        let m = Message::from_vec(&reply.unwrap()).unwrap();
        (m, one.got().split_off(before))
    };
    let (a, srv, udp, tcp) = (RecordType::A, RecordType::SRV, false, true);
    let alias = |owner: &str, own, first, last| {
        vec![
            format!("{owner} {own} alias.host.test."),
            format!("alias.host.test. {first} ok.alias.test."),
            format!("ok.alias.test. {last} 10.60.0.1"),
        ]
    };
    // dns.md §19.4
    for (name, kind, want) in [
        (
            "alias.node.consul",
            a,
            alias("alias.node.consul.", 5, 88, 77),
        ),
        (
            "alias.node.consul",
            RecordType::AAAA,
            alias("alias.node.consul.", 5, 88, 77),
        ),
        (
            "alias.service.consul",
            RecordType::ANY,
            alias("alias.service.consul.", 10, 10, 10),
        ),
        ("pq.query.consul", a, alias("pq.query.consul.", 20, 20, 20)),
        (
            "nx.node.consul",
            a,
            vec!["nx.node.consul. 5 nx.host.test.".into()],
        ),
    ] {
        for tcp in [udp, tcp] {
            let (m, got) = ask(name, kind, tcp).await;
            assert_eq!(records(&m.answers), want, "{name} {kind}");
            let flags = (m.metadata.authoritative, m.metadata.recursion_available);
            assert_eq!((flags, m.metadata.truncation), ((true, true), false));
            assert_eq!(m.metadata.response_code, ResponseCode::NoError);
            let got = &got[..];
            assert_eq!((got.len(), got[0].tcp), (1, tcp), "{name}");
            assert_eq!(got[0].query.queries[0].query_type, a);
            // dns.md §19.4: also for a client that did not set it, as here.
            assert!(got[0].query.metadata.recursion_desired, "{name}");
        }
    }
    let (m, _) = ask("alias.service.consul", srv, udp).await;
    assert_eq!(
        records(&m.answers),
        ["alias.service.consul. 10 1 1 80 alias.host.test."]
    );
    assert_eq!(records(&m.additionals), alias("", 0, 10, 10)[1..]);

    // The first does not fit beside the CNAME, the second not into the packet of the recursor.
    for (name, count) in [("full", 28), ("long", 40)] {
        let node = format!("{name}.node.consul");
        let (m, _) = ask(&node, a, udp).await;
        assert_eq!(
            (m.answers.len(), m.metadata.truncation),
            (1, true),
            "{name}"
        );
        let (m, _) = ask(&node, a, tcp).await;
        assert_eq!((m.answers.len(), m.metadata.truncation), (1 + count, false));
        // Beside SRV it is only left out.
        let (m, _) = ask(&format!("{name}.service.consul"), srv, udp).await;
        assert_eq!((m.answers.len(), m.additionals.len()), (1, 0), "{name}");
    }

    // Nobody is asked.
    for (name, kind) in [
        ("ok.service.consul", RecordType::CNAME),
        ("ok.node.consul", RecordType::TXT),
        ("ours.node.consul", a),
        ("ours.service.consul", srv),
    ] {
        let (m, got) = ask(name, kind, udp).await;
        assert_eq!(m.additionals.len(), 0, "{name}");
        assert!(m.answers.len() < 2 && got.is_empty(), "{name} {kind}");
    }
    let stranger = "203.0.113.9:4000".parse().unwrap();
    let before = one.got().len();
    let reply = dns.answer(&query("ok.node.consul", a), stranger, udp).await;
    let m = Message::from_vec(&reply.unwrap()).unwrap();
    assert_eq!(records(&m.answers), ["ok.node.consul. 5 ok.host.test."]);
    assert!(!m.metadata.recursion_available);
    assert_eq!(one.got().len(), before);
}

// req: DNSS-003, DNS-004
#[tokio::test]
async fn a_chain_fits_or_stays_out() {
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    // 504 bytes with all 28 addresses, as much as a client without EDNS gets (dns.md §13), and 505.
    node(&server, "x", "full.a.test").await;
    node(&server, "y", "full.ab.test").await;
    node(&server, "z", "some.host.test").await;
    for (more, name, count) in [
        ("", "x", 1 + 28),
        ("", "y", 1),
        ("", "z", 1 + 20),
        ("disable_compression = true", "z", 1),
    ] {
        let dns = dns(&server, &recursors(&[one.addr], more));
        let query = a(&format!("{name}.node.consul"));
        let reply = dns.answer(&query, common::client(), false).await.unwrap();
        let m = Message::from_vec(&reply).unwrap();
        let got = (m.answers.len(), m.metadata.truncation);
        assert_eq!(got, (count, count == 1), "{name} {more}");
        assert_eq!(reply.len() == 504, name == "x");
    }
}

// req: DNSS-003, SEC-007
#[tokio::test]
async fn no_more_than_eight_host_names_are_followed() {
    // ruling: REC-Q10
    let (server, _dir) = server().await;
    let one = Recursor::start(1).await;
    let service = json!({"Service": "far", "Port": 80});
    for i in 0..10 {
        let host = format!("alias.n{i}.test");
        let body = json!({"Node": format!("far-{i}"), "Address": host, "Service": service});
        register(&server, body).await;
    }
    let dns = dns(&server, &recursors(&[one.addr], ""));
    let m = common::ask(&dns, "far.service.consul", RecordType::SRV).await;
    assert_eq!(m.answers.len(), 10);
    assert_eq!(one.got().len(), 8);
    // The address that they share stands there once.
    assert_eq!(m.additionals.len(), 8 + 1);
    let mut names: Vec<_> = one.got().iter().map(recursor::Got::name).collect();
    names.sort();
    names.dedup();
    assert_eq!(names.len(), 8);
}

/// Lines that differ on purpose: unsu does not follow a host name under its own domain (ruling:
/// M6-Q36).
const KEPT: [&str; 5] = [
    "h-consul.node.consul A",
    "h-consul.node.consul AAAA",
    "h-consul.node.consul ANY",
    "s-consul.service.consul A",
    "s-consul.service.consul SRV",
];

// req: DNSS-003, DNS-003, DNS-004
#[tokio::test(flavor = "multi_thread")]
async fn the_recording_of_recursors() {
    open_files(4096);
    let (server, _dir) = common::on_loopback_m6().await;
    // `f9()` in `probe.py`. Each agent had host names of its own there; here all have those of `seq`.
    node(&server, "web-1", "10.9.0.1").await;
    for (name, host) in [
        ("ok", "ok.node-seq.test"),
        ("alias", "alias.node-seq.test"),
        ("half", "half.node-seq.test"),
        ("nx", "nx.node-seq.test"),
        ("servfail", "servfail.node-seq.test"),
        ("slow", "slow.node-seq.test"),
        ("back", "back.node-seq.test"),
        ("consul", "web-1.node.consul"),
        ("gone", "nosuch.node.consul"),
    ] {
        let service =
            json!({"ID": format!("s-{name}"), "Service": format!("s-{name}"), "Port": 80});
        let body = json!({"Node": format!("h-{name}"), "Address": host, "Service": service});
        register(&server, body).await;
    }
    // Nobody reads there.
    let (dead, _tcp) = recursor::both("127.0.0.1").await;
    let mut agents = JoinSet::new();
    for agent in ["seq", "fast", "port", "dead", "flag", "none"] {
        let two = Recursor::start(2).await;
        let one = match agent {
            // `resolver()` in `probe.py` has only UDP on the other port.
            "port" => Recursor::without_tcp(1).await,
            _ => Recursor::start(1).await,
        };
        let dead = dead.local_addr().unwrap();
        // `run.sh`
        let hcl = match agent {
            "fast" => recursors(&[one.addr, two.addr], "recursor_timeout = \"500ms\""),
            "port" => recursors(&[one.addr], ""),
            "dead" => recursors(&[dead, two.addr], ""),
            "flag" => recursors(&[two.addr, one.addr], ""),
            "none" => String::new(),
            _ => recursors(&[one.addr, two.addr], ""),
        };
        let dns = common::dns_m6(&server, &hcl);
        agents.spawn(async move {
            let _recursors = (one, two);
            replay(agent, dns).await
        });
    }
    let (mut same, mut kept) = (0, 0);
    while let Some(counts) = agents.join_next().await {
        let counts = counts.unwrap();
        same += counts[0];
        kept += counts[1];
    }
    assert_eq!((same, kept), (492, 30));
}

/// The lines of `agent`: how many are equal, and how many are not on purpose.
async fn replay(agent: &str, dns: Dns) -> [usize; 2] {
    let mut lines = load_m6("f9");
    lines.retain(|l| l.agent == agent && l.case == "recurse");
    assert_eq!(lines.len(), 87);
    let mut kept = 0;
    let mut wrong = Vec::new();
    // Together, as many wait; fewer than the places for one client.
    let mut lines = lines.into_iter();
    loop {
        let mut asked = JoinSet::new();
        // Of all of them: several lines need the same of a recursor, and one that comes later waits
        // for the rest of a search under way.
        let start = Instant::now();
        for line in lines.by_ref().take(40) {
            let dns = dns.clone();
            asked.spawn(async move {
                let reply = dns
                    .answer(&line.request, common::client(), line.is_tcp())
                    .await;
                (line, reply.unwrap(), start.elapsed())
            });
        }
        if asked.is_empty() {
            break;
        }
        for (line, reply, took) in asked.join_all().await {
            let query = format!("{agent} {}", line.query);
            let got = canon(&Message::from_vec(&reply).unwrap());
            let host = format!("node-{agent}.test");
            let want = canon(line.response.as_ref().unwrap());
            let want: Vec<_> = want
                .iter()
                .map(|l| l.replace(&host, "node-seq.test"))
                .collect();
            let is_kept = KEPT.iter().any(|k| line.query == format!("{k} udp"));
            kept += usize::from(is_kept);
            if (got == want) == is_kept {
                wrong.push(format!("{query}:\n  {got:?}\n  {want:?}"));
            }
            // How long Consul waited: each recursor has its time.
            let recorded = line.json["seconds"].as_f64().unwrap();
            if took.as_secs_f64() < recorded - 0.1 {
                wrong.push(format!("{query}: after {took:?}, not {recorded} s"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    [87 - kept, kept]
}

// req: DNS-001, DNSS-003
// ruling: M13-Q13
#[tokio::test]
async fn dns_answers_during_the_change() {
    let (server, _dir) = server().await;
    let (one, two) = (Recursor::start(1).await, Recursor::start(2).await);
    let config =
        |hcl: &str| support::config(Path::new("/unused"), "", &format!("{}{hcl}", common::DC));
    let with =
        |of: &Recursor, ttl: &str| config(&recursors(&[of.addr], &format!("node_ttl = \"{ttl}\"")));
    let dns = dns(&server, &recursors(&[one.addr], "node_ttl = \"1s\""));
    let (_dns, udp, tcp) = listen(dns.clone()).await;
    let web = a("web-1.node.consul");
    let ttl = |m: &Message| m.answers.first().map(|r| r.ttl);
    assert_eq!(ttl(&over_udp(udp, &web).await), Some(1));
    assert_eq!(
        data(&over_udp(udp, &a("ok.test")).await),
        found("10.60.0.1")
    );

    // It waits for the first recursor, in vain. The second, which would answer, is for those after it.
    let mut late = waiting(tcp, &a("1slow.test")).await;
    timeout(BOUND, async {
        while !one.got().iter().any(|g| g.name().starts_with("1slow")) {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    dns.replace(with(&two, "2s"));
    assert_eq!(ttl(&over_udp(udp, &web).await), Some(2));
    assert_eq!(ttl(&over_tcp(tcp, &web).await), Some(2));
    assert_eq!(
        data(&over_udp(udp, &a("ok.test")).await),
        found("10.60.0.2")
    );
    assert_failed(&next(&mut late).await);

    // Nobody goes without an answer, and each has one state.
    let asking = tokio::spawn(async move {
        for _ in 0..300 {
            let m = over_udp(udp, &web).await;
            assert_eq!(data(&m), found("10.9.0.1"));
            assert!(matches!(ttl(&m), Some(1 | 2)));
        }
    });
    while !asking.is_finished() {
        dns.replace(with(&one, "1s"));
        dns.replace(with(&two, "2s"));
        sleep(Duration::from_millis(1)).await;
    }
    asking.await.unwrap();

    // Without recursors RA is not set.
    dns.replace(config(""));
    let m = over_udp(udp, &a("ok.test")).await;
    assert!(!m.metadata.recursion_available);
    assert_eq!(data(&m), (ResponseCode::Refused, vec![]));
}
