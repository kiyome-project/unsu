//! M4d task 1 item b: one gossip member with the tags of a recorded fixture, started as
//! `crates/unsu-agent/tests/gossip_reference.rs` starts its pools (timings of gossip.md 9.1, 9.2).
//! usage: m4d-mimic NAME IP JOIN_IP TAGS_JSON LIVE_SECS [KEY=VALUE...]
//! The fixture's `member.Tags` are used without `bootstrap`; KEY=VALUE pairs set or add tags.
//! Joins JOIN_IP:8301, stays LIVE_SECS, leaves gracefully, then stops 15 s later.
#![allow(clippy::unwrap_used, clippy::expect_used)] // probe program

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use kiyome_core::Env;
use kiyome_gossip::{
    MemberlistConfig, Pool, PoolConfig, SerfConfig, SerfTimings, Timings, TokioTransport, Vsn,
};
use tokio::net::{TcpListener, UdpSocket};
use tokio_util::sync::CancellationToken;

const S: Duration = Duration::from_secs(1);

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (name, ip, join, file, live) = (&a[1], &a[2], &a[3], &a[4], &a[5]);
    let ip: IpAddr = ip.parse().unwrap();
    let f: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    let mut tags: BTreeMap<String, String> = serde_json::from_value(f["member"]["Tags"].clone()).unwrap();
    tags.remove("bootstrap");
    for kv in &a[6..] {
        let (k, v) = kv.split_once('=').unwrap();
        tags.insert(k.into(), v.into());
    }
    println!("tags {}", serde_json::to_string(&tags).unwrap());
    // gossip.md §9.1, LAN column, row by row as gossip_reference.rs
    let lan = Timings {
        gossip_interval: Duration::from_millis(200),
        gossip_nodes: 3,
        probe_interval: S,
        probe_timeout: Duration::from_millis(500),
        indirect_checks: 3,
        retransmit_mult: 4,
        suspicion_mult: 4,
        suspicion_max_mult: 6,
        awareness_max_mult: 8,
        tcp_timeout: 10 * S,
        push_pull_interval: 30 * S,
        gossip_to_the_dead: 30 * S,
        dead_node_reclaim: 30 * S,
        tcp_fallback_ping: true,
        handoff_queue_depth: 1024,
    };
    // gossip.md §9.2
    let serf = SerfTimings {
        broadcast_timeout: 5 * S,
        leave_propagate_delay: 3 * S,
        reap_interval: 15 * S,
        reconnect_interval: 30 * S,
        reconnect_timeout: 72 * 3600 * S,
        tombstone_timeout: 24 * 3600 * S,
        recent_intent_timeout: 300 * S,
        queue_check_interval: 30 * S,
        query_timeout_mult: 16,
    };
    let addr = SocketAddr::new(ip, 8301);
    let udp = UdpSocket::bind(addr).await.unwrap();
    let listener = TcpListener::bind(addr).await.unwrap();
    let vsn = Vsn([1, 5, 2, 2, 5, 4]); // gossip.md §3, §8.1 (obs)
    let ml = MemberlistConfig::new(name.into(), addr, lan, kiyome_gossip::Framing::new(), vsn, Vec::new()).unwrap();
    let cfg = PoolConfig::new(ml, SerfConfig::new(tags, serf).unwrap());
    let (pool, _events) = Pool::start(TokioTransport, udp, listener, cfg, Env::system().unwrap(), CancellationToken::new())
        .await
        .unwrap();
    println!("joined {:?}", pool.join(&[format!("{join}:8301")]).await);
    tokio::time::sleep(Duration::from_secs(live.parse().unwrap())).await;
    println!("leave {:?}", pool.leave().await);
    tokio::time::sleep(15 * S).await;
    pool.shutdown().await;
    println!("stopped");
}
