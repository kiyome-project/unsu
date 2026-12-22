//! Interop of the `kiyome-gossip` `Pool` with Consul 2.1.1 agents (`devenv/compose.yaml`, profile
//! `gossip`). Run only through `NETWORK=unsu_gossip IP=10.89.244.50 ./dev cargo nextest run -p
//! unsu-agent --run-ignored only --test-threads 1`, so the test container sits on the internal
//! network at the address the agents know, and no agent gains egress. One test at a time, so no
//! node refutes another's state. A rerun needs a fresh pool: `./dev compose --profile gossip
//! down -v`, then `up -d` (the joiner's `retry_join` stops after its first success).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kiyome_core::{Env, Rng};
use kiyome_gossip::internals::PushPull;
use kiyome_gossip::internals::encode_push_pull;
use kiyome_gossip::internals::lzw::lzw_compress;
use kiyome_gossip::internals::serf::{EventEntry, EventSlot, SerfMsg, SerfPushPull, encode_serf};
use kiyome_gossip::internals::wire::{Msg, decode};
use kiyome_gossip::{
    EventStream, Framing, Keyring, KeyringHandle, MemberStatus, MemberlistConfig, Pool, PoolConfig,
    SecretKey, SerfConfig, SerfEvent, SerfTimings, Timings, TokioTransport, Transport, Vsn,
};
use kiyome_testkit::SeededRng;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio_util::sync::CancellationToken;

/// The test container's static address on `unsu_gossip`.
const LOCAL: Ipv4Addr = Ipv4Addr::new(10, 89, 244, 50);
const SERVER: &str = "10.89.244.11";
const SERVER_HEAL: &str = "10.89.244.12";
const SERVER_ENC: &str = "10.89.244.21";
const JOINER: &str = "10.89.244.31";
/// M4b-Q14: base64 of `unsu-test-key-not-a-secret-00001` (config.md §9.6), as `server-enc.hcl`.
const KEY: &str = "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=";
const S: Duration = Duration::from_secs(1);
/// `Vsn` of every Consul 2.1.1 member (gossip.md §3, §8.1 obs).
const VSN: Vsn = Vsn([1, 5, 2, 2, 5, 4]);
/// `GET /v1/agent/members` of a 2.1.1 client (gossip.md §4); `dc` and `id` are set per test.
const CLIENT_TAGS: &str =
    include_str!("../../../fixtures/wire/gossip/consul-2.1.1-lan-client-tags.json");

/// The LAN column of gossip.md §9.1, row by row.
fn lan() -> Timings {
    Timings {
        gossip_interval: Duration::from_millis(200), // §9.1 Gossip interval, LAN (obs)
        gossip_nodes: 3,                             // §9.1 Gossip nodes per tick, LAN (obs)
        probe_interval: S,                           // §9.1 Probe interval, LAN (obs)
        probe_timeout: Duration::from_millis(500),   // §9.1 Probe timeout, LAN (obs)
        indirect_checks: 3,                          // §9.1 Indirect probe peers (lib)
        retransmit_mult: 4,                          // §9.1 Retransmit multiplier, LAN (obs)
        suspicion_mult: 4,                           // §9.1 Suspicion multiplier, LAN (obs)
        suspicion_max_mult: 6,                       // §9.1 Suspicion maximum multiplier (lib)
        awareness_max_mult: 8,                       // §9.1 Awareness maximum multiplier (lib)
        tcp_timeout: 10 * S,                         // §9.1 TCP stream timeout, LAN
        push_pull_interval: 30 * S,                  // §9.1 Push/pull interval, LAN (obs)
        gossip_to_the_dead: 30 * S,                  // §9.1 Gossip-to-the-dead window, LAN (lib)
        dead_node_reclaim: 30 * S,                   // §9.1 Dead node reclaim time (c1.16)
        tcp_fallback_ping: true,                     // §9.1 TCP fallback ping (lib)
        handoff_queue_depth: 1024,                   // §9.1 Hand-off queue depth (lib)
    }
}

/// The Serf rows of gossip.md §9.2.
fn serf_timings() -> SerfTimings {
    const MIN: Duration = Duration::from_secs(60);
    const HOUR: Duration = Duration::from_secs(3600);
    SerfTimings {
        broadcast_timeout: 5 * S,       // §9.2 Broadcast timeout (lib)
        leave_propagate_delay: 3 * S,   // §9.2 Leave propagate delay (c1.16)
        reap_interval: 15 * S,          // §9.2 Reap interval (lib)
        reconnect_interval: 30 * S,     // §9.2 Reconnect interval (obs)
        reconnect_timeout: 72 * HOUR,   // §9.2 Reconnect timeout (c1.16)
        tombstone_timeout: 24 * HOUR,   // §9.2 Tombstone timeout (lib)
        recent_intent_timeout: 5 * MIN, // §9.2 Recent intent timeout (lib)
        queue_check_interval: 30 * S,   // §9.2 Queue check interval (lib)
        query_timeout_mult: 16,         // §9.2 Query timeout multiplier (lib)
    }
}

/// The fixture's client tags with this node's `dc` and `id`.
fn tags(dc: &str, id: &str) -> BTreeMap<String, String> {
    let f: Value = serde_json::from_str(CLIENT_TAGS).unwrap();
    let mut t: BTreeMap<String, String> =
        serde_json::from_value(f["member"]["Tags"].clone()).unwrap();
    t.insert("dc".into(), dc.into());
    t.insert("id".into(), id.into());
    t
}

/// Framing with the M4b-Q14 key, as `server-enc.hcl`.
fn keyed() -> Framing {
    let k = SecretKey::from_base64(KEY).unwrap();
    Framing::new().with_keyring(KeyringHandle::new(Keyring::new(Vec::new(), k)))
}

/// Starts `name` on `LOCAL:port` over `t`, with the gossip key when `key` is set.
async fn start<T>(
    t: T,
    name: &str,
    port: u16,
    tags: BTreeMap<String, String>,
    key: bool,
) -> (Pool<T>, EventStream)
where
    T: Transport<Udp = UdpSocket, Listener = TcpListener>,
{
    let udp = UdpSocket::bind((LOCAL, port)).await.unwrap();
    let listener = TcpListener::bind((LOCAL, port)).await.unwrap();
    let framing = if key { keyed() } else { Framing::new() };
    let advertise = SocketAddr::from((LOCAL, port));
    let ml =
        MemberlistConfig::new(name.into(), advertise, lan(), framing, VSN, Vec::new()).unwrap();
    let serf = SerfConfig::new(tags, serf_timings()).unwrap();
    Pool::start(
        t,
        udp,
        listener,
        PoolConfig::new(ml, serf),
        Env::system().unwrap(),
        CancellationToken::new(),
    )
    .await
    .unwrap()
}

/// Polls `f` every 500 ms until it returns `Some`, for at most `limit`.
async fn until<T, F, Fut>(what: &str, limit: Duration, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let end = tokio::time::Instant::now() + limit;
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(tokio::time::Instant::now() < end, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// A raw HTTP/1.1 GET of `path` on `host:8500` (http-api.md §4), as JSON; `None` on any failure.
async fn get(host: &str, path: &str) -> Option<Value> {
    let req = format!("GET {path} HTTP/1.1\r\nHost: {host}:8500\r\nConnection: close\r\n\r\n");
    let raw = tokio::time::timeout(10 * S, async {
        let mut s = TcpStream::connect((host, 8500)).await.ok()?;
        s.write_all(req.as_bytes()).await.ok()?;
        let mut raw = Vec::new();
        s.take(1 << 20).read_to_end(&mut raw).await.ok()?; // 1 MiB
        Some(raw)
    })
    .await
    .ok()??;
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = String::from_utf8_lossy(&raw[..split]).to_ascii_lowercase();
    if !head.starts_with("http/1.1 200") {
        return None;
    }
    let mut body = raw[split + 4..].to_vec();
    if head.contains("transfer-encoding: chunked") {
        body = dechunk(&body)?;
    }
    serde_json::from_slice(&body).ok()
}

/// The data of a chunked HTTP/1.1 body.
fn dechunk(mut b: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let eol = b.windows(2).position(|w| w == b"\r\n")?;
        let size = std::str::from_utf8(b.get(..eol)?).ok()?.split(';').next()?;
        let n = usize::from_str_radix(size.trim(), 16).ok()?;
        if n == 0 {
            return Some(out);
        }
        let start = eol.checked_add(2)?;
        let stop = start.checked_add(n)?;
        out.extend_from_slice(b.get(start..stop)?);
        b = b.get(stop.checked_add(2)?..)?;
    }
}

/// Waits up to 120 s for `host` to have a Raft leader.
async fn leader(host: &str) {
    until("a leader", 120 * S, || async {
        get(host, "/v1/status/leader")
            .await
            .filter(|v| v.as_str().is_some_and(|l| !l.is_empty()))
    })
    .await;
}

/// `name` in `host`'s `/v1/agent/members`.
async fn consul_member(host: &str, name: &str) -> Option<Value> {
    let list = get(host, "/v1/agent/members").await?;
    list.as_array()?.iter().find(|m| m["Name"] == name).cloned()
}

/// Waits until `host` lists `name` with Serf `Status` `status` (gossip.md §13.1).
async fn consul_status(host: &str, name: &str, status: u64, limit: Duration) -> Value {
    until(
        &format!("{name} at status {status} on {host}"),
        limit,
        || async {
            consul_member(host, name)
                .await
                .filter(|m| m["Status"] == status)
        },
    )
    .await
}

/// Waits until `pool` holds `name` at `status`.
async fn pool_status<T: Transport>(
    pool: &Pool<T>,
    name: &str,
    status: MemberStatus,
    limit: Duration,
) {
    until(&format!("{name} {status:?} in the pool"), limit, || async {
        pool.members()
            .iter()
            .any(|m| m.name == name && m.status == status)
            .then_some(())
    })
    .await;
}

/// The first test's checks against a one-server pool at `host` named `server`, joined by
/// `name` on `port` (ADR-0004; gossip.md §12.4, §13.1, §13.4, §15).
async fn joins_consul_pool(
    host: &str,
    server: &str,
    dc: &str,
    name: &str,
    id: &str,
    port: u16,
    key: bool,
) {
    leader(host).await;
    let want = tags(dc, id);
    let (pool, mut events) = start(TokioTransport, name, port, want.clone(), key).await;
    pool.join(&[format!("{host}:8301")]).await.unwrap();

    let m = consul_status(host, name, 1, 30 * S).await;
    assert_eq!(m["Tags"], serde_json::to_value(&want).unwrap(), "{m}");
    assert!(
        pool.members()
            .iter()
            .any(|m| m.name == server && m.tags.get("role").map(String::as_str) == Some("consul")),
        "{:?}",
        pool.members()
    );
    // §12.4 step 5: the join replays the server's buffer (ignore_old_events_on_join is false).
    tokio::time::timeout(10 * S, async {
        loop {
            match events.recv().await {
                Some(SerfEvent::User(e)) if e.name == "consul:new-leader" => {
                    assert_eq!(e.payload, server.as_bytes());
                    break;
                }
                Some(_) => {}
                None => panic!("event stream closed"),
            }
        }
    })
    .await
    .expect("consul:new-leader replayed");
    until("the node in the catalog", 30 * S, || async {
        let nodes = get(host, "/v1/catalog/nodes").await?;
        nodes
            .as_array()?
            .iter()
            .any(|n| n["Node"] == name)
            .then_some(())
    })
    .await;

    // ADR-0004: alive on every sample through 35 s of probing.
    for _ in 0..35 {
        tokio::time::sleep(S).await;
        let m = consul_member(host, name).await.expect("listed");
        assert_eq!(m["Status"], 1, "{m}");
    }
    let c = pool
        .coordinate_of(server)
        .expect("a coordinate of the server");
    assert_eq!(c.vec.len(), 8, "{c:?}");
    assert!(
        c.vec
            .iter()
            .chain([&c.error, &c.adjustment, &c.height])
            .all(|x| x.is_finite()),
        "{c:?}"
    );

    pool.leave().await.unwrap();
    consul_status(host, name, 3, 30 * S).await;
    pool.shutdown().await;
}

// req: WIRE-002, WIRE-008
#[tokio::test]
#[ignore = "needs the gossip profile"]
async fn kiyome_member_joins_a_consul_lan_pool() {
    let id = "00000000-0000-4000-8000-000000000101";
    joins_consul_pool(
        SERVER,
        "gossip-server",
        "gossip",
        "kiyome-join",
        id,
        8311,
        false,
    )
    .await;
}

// req: WIRE-001, WIRE-008
#[tokio::test]
#[ignore = "needs the gossip profile"]
async fn consul_agent_joins_a_kiyome_member() {
    let want = tags("gossip", "00000000-0000-4000-8000-000000000102");
    let (pool, _events) = start(TokioTransport, "kiyome-listen", 8301, want.clone(), false).await;
    // The joiner retry-joins 10.89.244.50:8301 every 2 s (`joiner.hcl`).
    pool_status(&pool, "gossip-joiner", MemberStatus::Alive, 60 * S).await;
    let m = consul_status(JOINER, "kiyome-listen", 1, 30 * S).await;
    assert_eq!(m["Tags"], serde_json::to_value(&want).unwrap(), "{m}");
    pool.leave().await.unwrap();
    pool.shutdown().await;
}

// req: WIRE-006
#[tokio::test]
#[ignore = "needs the gossip profile"]
async fn kiyome_member_joins_an_encrypted_consul_pool() {
    let id = "00000000-0000-4000-8000-000000000103";
    joins_consul_pool(
        SERVER_ENC,
        "gossip-server-enc",
        "gossip-enc",
        "kiyome-enc",
        id,
        8321,
        true,
    )
    .await;
}

// req: WIRE-006
#[tokio::test]
#[ignore = "needs the gossip profile"]
async fn plaintext_member_is_refused_by_the_encrypted_pool() {
    leader(SERVER_ENC).await;
    let t = tags("gossip-enc", "00000000-0000-4000-8000-000000000104");
    let (pool, _events) = start(TokioTransport, "kiyome-plain", 8331, t, false).await;
    let err = pool
        .join(&[format!("{SERVER_ENC}:8301")])
        .await
        .unwrap_err();
    // gossip.md §8.5: Consul seals its `err` reply, which a node without keys cannot open.
    assert!(
        err.to_string()
            .contains("remote state is encrypted and encryption is not configured"),
        "{err}"
    );
    // The same plaintext push/pull, with the reply opened by the key: Consul's text (§7).
    let request = encode_push_pull(&PushPull {
        join: true,
        ..PushPull::default()
    });
    let request = Framing::new().seal_stream(&request).unwrap();
    let reply = tokio::time::timeout(10 * S, async {
        let mut s = TcpStream::connect((SERVER_ENC, 8301)).await.unwrap();
        s.write_all(&request).await.unwrap();
        keyed().read_stream_reply(&mut s).await.unwrap()
    })
    .await
    .expect("the err reply within 10 s");
    let Msg::Err(e) = decode(&reply).unwrap() else {
        panic!("not an err reply: {reply:?}");
    };
    assert_eq!(
        e.error,
        "encryption is configured but remote state is not encrypted"
    );
    pool.shutdown().await;
}

// req: WIRE-002
#[tokio::test]
#[ignore = "needs the gossip profile"]
async fn long_lzw_stream_is_accepted_by_consul() {
    leader(SERVER).await;
    let name = "kiyome-lzw";
    let (pool, _events) = start(
        TokioTransport,
        name,
        8341,
        tags("gossip", "00000000-0000-4000-8000-000000000105"),
        false,
    )
    .await;
    let rng = SeededRng::new(29);
    let mut slots: Vec<Option<EventSlot>> = vec![None; 512]; // gossip.md §12.4: 512 slots
    for i in 0..64u64 {
        let payload: Vec<u8> = (0..38)
            .flat_map(|_| rng.next_u64().to_le_bytes())
            .take(300)
            .collect();
        let ev = format!("lzw-{i}");
        pool.user_event(&ev, &payload, false).unwrap();
        slots[usize::try_from(i).unwrap()] = Some(EventSlot {
            ltime: i,
            events: vec![EventEntry { name: ev, payload }],
        });
    }
    // gossip.md §8.4: past the full table (3839 codes after 257); 8192 bytes hold at most 5461
    // codes of 12 bits, so more bytes mean more codes. The push/pull carries this event buffer.
    let state = encode_serf(&SerfMsg::PushPull(SerfPushPull {
        events: slots,
        event_ltime: 64,
        ..SerfPushPull::default()
    }));
    let push_pull = encode_push_pull(&PushPull {
        join: true,
        nodes: Vec::new(),
        user_state: state,
    });
    // A lower bound on the bytes sent: the event buffer travels whole (§12.4), plus the nodes.
    let compressed = lzw_compress(&push_pull).len();
    assert!(compressed > 8192, "{compressed}");

    pool.join(&[format!("{SERVER}:8301")]).await.unwrap();
    consul_status(SERVER, name, 1, 30 * S).await;
    pool.leave().await.unwrap();
    pool.shutdown().await;
}

/// `TokioTransport` that drops all traffic with `peer` while `cut` is on, and streams `peer`
/// opens to it while `inbound` is on.
#[derive(Clone)]
struct Partition {
    peer: IpAddr,
    cut: Arc<AtomicBool>,
    inbound: Arc<AtomicBool>,
}

impl Partition {
    fn blocks(&self, ip: IpAddr) -> bool {
        ip == self.peer && self.cut.load(Ordering::SeqCst)
    }
}

impl Transport for Partition {
    type Udp = UdpSocket;
    type Stream = TcpStream;
    type Listener = TcpListener;

    async fn send_to(&self, s: &UdpSocket, buf: &[u8], to: SocketAddr) -> io::Result<usize> {
        if self.blocks(to.ip()) {
            return Ok(buf.len());
        }
        TokioTransport.send_to(s, buf, to).await
    }

    async fn recv_from(&self, s: &UdpSocket, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        loop {
            let (n, from) = TokioTransport.recv_from(s, buf).await?;
            if !self.blocks(from.ip()) {
                return Ok((n, from));
            }
        }
    }

    async fn accept(&self, l: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
        loop {
            let (s, from) = TokioTransport.accept(l).await?;
            let inbound = from.ip() == self.peer && self.inbound.load(Ordering::SeqCst);
            if !self.blocks(from.ip()) && !inbound {
                return Ok((s, from));
            }
        }
    }

    async fn connect(&self, to: SocketAddr) -> io::Result<TcpStream> {
        if self.blocks(to.ip()) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        TokioTransport.connect(to).await
    }

    async fn resolve(&self, host: &str) -> io::Result<Vec<IpAddr>> {
        TokioTransport.resolve(host).await
    }

    fn udp_local_addr(&self, s: &UdpSocket) -> io::Result<SocketAddr> {
        TokioTransport.udp_local_addr(s)
    }

    fn listener_local_addr(&self, l: &TcpListener) -> io::Result<SocketAddr> {
        TokioTransport.listener_local_addr(l)
    }
}

// req: WIRE-002
#[tokio::test]
#[ignore = "needs the gossip profile"]
async fn late_partition_heals_through_reconnect() {
    leader(SERVER_HEAL).await;
    let (name, server) = ("kiyome-heal", "gossip-server-heal");
    let (cut, inbound) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let t = Partition {
        peer: SERVER_HEAL.parse().unwrap(),
        cut: cut.clone(),
        inbound: inbound.clone(),
    };
    let tags = tags("gossip-heal", "00000000-0000-4000-8000-000000000106");
    let (pool, _events) = start(t, name, 8351, tags, false).await;
    pool.join(&[format!("{SERVER_HEAL}:8301")]).await.unwrap();
    consul_status(SERVER_HEAL, name, 1, 30 * S).await;

    cut.store(true, Ordering::SeqCst);
    // The HTTP API is not gossip, so the partition leaves it reachable.
    consul_status(SERVER_HEAL, name, 4, 120 * S).await;
    pool_status(&pool, server, MemberStatus::Failed, 120 * S).await;
    // gossip.md §9.1: past the 30 s gossip-to-the-dead window, so only a reconnect (§13.6) heals.
    tokio::time::sleep(45 * S).await;
    // Consul's reconnect streams stay refused, so only kiyome's own reconnect can heal; UDP is
    // open both ways.
    inbound.store(true, Ordering::SeqCst);
    cut.store(false, Ordering::SeqCst);

    // §9.2: one 30 s reconnect tick (probability 1 with one failed member, §13.6), plus slack.
    let end = tokio::time::Instant::now() + 40 * S;
    consul_status(SERVER_HEAL, name, 1, 40 * S).await;
    pool_status(
        &pool,
        server,
        MemberStatus::Alive,
        end - tokio::time::Instant::now(),
    )
    .await;
    inbound.store(false, Ordering::SeqCst);
    pool.leave().await.unwrap();
    pool.shutdown().await;
}
