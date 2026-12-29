//! How fast DNS answers over UDP, and with how much memory. Run it alone, from a release build:
//! `MEMORY=8g ./dev cargo test --release -p unsu-dns --test load -- --ignored --nocapture`.
#![allow(clippy::unwrap_used, clippy::print_stdout, clippy::indexing_slicing)] // test-only crate

mod common;

use std::time::Duration;

use common::recursor::{Recursor, open_files, recursors};
use common::{dns, on_loopback, query, register};
use hickory_proto::op::{Message, ResponseCode};
use hickory_proto::rr::RecordType;
use serde_json::json;
use tokio::net::UdpSocket;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};
use unsu_dns::DnsServer;

/// Each asks again once it has its answer.
const CLIENTS: usize = 32;
/// The clients of the flood.
const FLOOD: usize = 64;
/// The queries that wait for a recursor: one for each place there is.
const WAITING: usize = 128;
const TIME: Duration = Duration::from_secs(5);
const HUGE: usize = 10_000;

/// A line of `/proc/self/status` (proc(5), Linux).
fn memory(field: &str) -> String {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|l| l.strip_prefix(field));
    line.unwrap().trim().to_owned()
}

/// The sockets of as many queries that wait for `recursor`, half of them of each of two clients.
async fn wait(count: usize, to: (&str, u16), recursor: &Recursor) -> Vec<UdpSocket> {
    let mut all = Vec::new();
    for i in 0..count {
        let client = ["127.0.0.2:0", "127.0.0.3:0"][i % 2];
        let io = UdpSocket::bind(client).await.unwrap();
        let query = query(&format!("slow.n{i}.test"), RecordType::A);
        io.send_to(&query, to).await.unwrap();
        all.push(io);
    }
    let asked = async {
        while recursor.got().len() < count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(Duration::from_secs(5), asked).await.unwrap();
    all
}

// req: DNS-006
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn queries_a_second() {
    let (server, _dir) = on_loopback(true).await;
    for i in 1..=3 {
        let service = json!({"Service": "web", "Port": 80, "Tags": ["v1", "primary"]});
        let web = json!({"Node": format!("web-{i}"), "Address": format!("10.9.0.{i}"), "Service": service});
        register(&server, web).await;
    }
    let mut writes = JoinSet::new();
    for i in 0..HUGE {
        let server = server.clone();
        writes.spawn(async move {
            let ip = format!("10.1.{}.{}", i / 250, i % 250);
            let service = json!({"Service": "huge", "Port": 80});
            let body = json!({"Node": format!("huge-{i}"), "Address": ip, "Service": service});
            register(&server, body).await;
        });
        if writes.len() == 64 {
            writes.join_next().await.unwrap().unwrap();
        }
    }
    writes.join_all().await;
    // The slower way, as a reply has to name its source.
    let udp = UdpSocket::bind("0.0.0.0:0").await.unwrap();
    unsu_sys::local_addresses(&udp).unwrap();
    let to = ("127.0.0.1", udp.local_addr().unwrap().port());
    // It answers nothing within a case.
    open_files(4096);
    let silent = Recursor::start(1).await;
    let hcl = recursors(&[silent.addr], "recursor_timeout = \"10s\"");
    let _dns = DnsServer::start(vec![udp], vec![], dns(&server, &hcl));

    println!("{CLIENTS} clients, memory before: {}", memory("VmRSS:"));
    for (name, kind, flood, waiting) in [
        ("web-1.node.consul", RecordType::A, 0, 0),
        ("web.service.consul", RecordType::SRV, 0, 0),
        ("primary.web.service.consul", RecordType::A, 0, 0),
        ("1.0.9.10.in-addr.arpa", RecordType::PTR, 0, 0),
        ("huge.service.consul", RecordType::A, 0, 0),
        ("web-1.node.consul", RecordType::A, FLOOD, 0),
        ("web-1.node.consul", RecordType::A, 0, WAITING),
    ] {
        let _waiting = wait(waiting, to, &silent).await;
        // Those that ask for the large service again and again, whatever they are told.
        let mut flooding = JoinSet::new();
        for _ in 0..flood {
            flooding.spawn(async move {
                let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
                io.connect(to).await.unwrap();
                let (query, mut reply) = (query("huge.service.consul", RecordType::A), [0; 4096]);
                loop {
                    io.send(&query).await.unwrap();
                    let _ = timeout(Duration::from_secs(5), io.recv(&mut reply)).await;
                }
            });
        }
        let end = Instant::now() + TIME;
        let mut clients = JoinSet::new();
        for _ in 0..CLIENTS {
            let query = query(name, kind);
            clients.spawn(async move {
                let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
                io.connect(to).await.unwrap();
                let (mut took, mut lost, mut refused) = (Vec::new(), 0, 0);
                let mut reply = [0; 4096];
                while Instant::now() < end {
                    let at = Instant::now();
                    io.send(&query).await.unwrap();
                    match timeout(Duration::from_secs(5), io.recv(&mut reply)).await {
                        Ok(len) => {
                            let m = Message::from_vec(&reply[..len.unwrap()]).unwrap();
                            match m.metadata.response_code {
                                ResponseCode::NoError => {
                                    assert_ne!(m.answers.len(), 0);
                                    took.push(at.elapsed());
                                }
                                // More than 8 lookups of the large service at once.
                                code => {
                                    assert_eq!(code, ResponseCode::ServFail);
                                    refused += 1;
                                }
                            }
                        }
                        Err(_) => lost += 1,
                    }
                }
                (took, [lost, refused])
            });
        }
        let (took, not): (Vec<_>, Vec<[i32; 2]>) = clients.join_all().await.into_iter().unzip();
        let mut took = took.concat();
        took.sort();
        let [lost, refused] = [0, 1].map(|i| not.iter().map(|n| n[i]).sum::<i32>());
        println!(
            "{name} {kind}, {flood} flooding, {waiting} waiting: {} queries/s, median {:?}, 99th percentile {:?}, lost {lost}, SERVFAIL {refused}, memory {}, at most {}",
            took.len() as u64 / TIME.as_secs(),
            took[took.len() / 2],
            took[took.len() * 99 / 100],
            memory("VmRSS:"),
            memory("VmHWM:"),
        );
    }
}

// req: DNS-006
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn relayed_queries_a_second() {
    let (server, _dir) = on_loopback(true).await;
    // It answers with what it got, as fast as a recursor can.
    let recursor = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let direct = recursor.local_addr().unwrap();
    let _recursor = tokio::spawn(async move {
        let mut packet = [0; 4096];
        loop {
            let (len, from) = recursor.recv_from(&mut packet).await.unwrap();
            packet[2] |= 0x80;
            recursor.send_to(&packet[..len], from).await.unwrap();
        }
    });
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let relayed = udp.local_addr().unwrap();
    let dns = dns(&server, &recursors(&[direct], ""));
    let _dns = DnsServer::start(vec![udp], vec![], dns);
    for (what, to) in [("asked directly", direct), ("through unsu", relayed)] {
        for count in [1, CLIENTS] {
            let end = Instant::now() + TIME;
            let mut clients = JoinSet::new();
            for i in 0..count {
                clients.spawn(async move {
                    let io = UdpSocket::bind("127.0.0.1:0").await.unwrap();
                    io.connect(to).await.unwrap();
                    // Of its own, as equal questions share a search.
                    let query = query(&format!("n{i}.test"), RecordType::A);
                    let (mut took, mut reply) = (Vec::new(), [0; 4096]);
                    while Instant::now() < end {
                        let at = Instant::now();
                        io.send(&query).await.unwrap();
                        let len = timeout(TIME, io.recv(&mut reply)).await.unwrap().unwrap();
                        assert_eq!(reply[3] & 0xf, 0, "{len} bytes");
                        took.push(at.elapsed());
                    }
                    took
                });
            }
            let mut took = clients.join_all().await.concat();
            took.sort();
            println!(
                "{count} clients, a recursor {what}: {} queries/s, median {:?}, 99th percentile {:?}",
                took.len() as u64 / TIME.as_secs(),
                took[took.len() / 2],
                took[took.len() * 99 / 100],
            );
        }
    }
}
