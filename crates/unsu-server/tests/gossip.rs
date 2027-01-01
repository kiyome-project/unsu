//! The LAN and WAN gossip pools: Consul's server tags against the recorded fixtures,
//! the keyring files, the merge checks and two servers joining on turmoil (`gossip.md` §2 to
//! §9, `config.md` §9.5, §9.6; WIRE-008, SEC-004, ARC-7).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_gossip::{MemberStatus, SecretKey, TurmoilTransport};
use serde_json::Value;
use support::{Result, capture, env, host, sim, within};
use tokio_util::sync::CancellationToken;
use unsu_config::Config;
use unsu_server::{
    GossipEvent, GossipOptions, LOG_TAG, Membership, UNSU_TAG, gossip_options, lan_timings,
    server_tags, wan_timings,
};

/// `GET /v1/agent/members` of a 2.1.1 server, LAN and WAN pool (`gossip.md` §4).
const LAN_TAGS: &str =
    include_str!("../../../fixtures/wire/gossip/consul-2.1.1-lan-server-tags.json");
const WAN_TAGS: &str =
    include_str!("../../../fixtures/wire/gossip/consul-2.1.1-wan-server-tags.json");
/// The keyring runs of `config.md` §9.6.
const KEYRING: &str = include_str!("../../../fixtures/config/golden/keyring.txt");
/// A 4-byte and a 20-byte key: base64 of `unsu` and `unsu-test-key-not-a-`.
const SHORT_KEY: &str = "dW5zdQ==";
const ODD_KEY: (&str, &[u8]) = ("dW5zdS10ZXN0LWtleS1ub3QtYS0=", b"unsu-test-key-not-a-");
const LAN: u16 = 8301; // gossip.md §2
const WAN: u16 = 8302; // gossip.md §2
const NO_KEY_TEXT: &str = "keyring doesn't include key provided with -encrypt, using keyring";

type Node = Arc<Membership<TurmoilTransport>>;

/// Key `Kn` of `keyring.txt` (`unsu-test-key-not-a-secret-0000N`, `config.md` §9.6).
fn key(n: u8) -> String {
    let mark = format!("(K{n}=");
    let line = KEYRING.lines().find(|l| l.contains(&mark)).unwrap();
    let rest = &line[line.find(&mark).unwrap() + mark.len()..];
    rest[..rest.find(')').unwrap()].to_owned()
}

/// The first-start content of `serf/local.keyring` in `keyring.txt`.
fn first_keyring_file() -> String {
    let line = KEYRING
        .lines()
        .find(|l| l.starts_with("600 /d/serf/local.keyring "))
        .unwrap();
    line["600 /d/serf/local.keyring ".len()..].to_owned()
}

/// Node ID of host `i`.
fn node_id(i: usize) -> uuid::Uuid {
    uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0000 | i as u128)
}

/// A server `s<i>` with data in `dir` and further HCL `extra`.
fn cfg(dir: &Path, i: usize, extra: &str) -> Arc<Config> {
    support::config(dir, "", &format!("node_name = \"{}\"\n{extra}", host(i)))
}

/// The fixture's `member.Tags` with `build` cut to its version.
fn fixture_tags(json: &str) -> BTreeMap<String, String> {
    let v: Value = serde_json::from_str(json).unwrap();
    let mut t = serde_json::from_value(v["member"]["Tags"].clone()).unwrap();
    cut_build(&mut t);
    t
}

fn cut_build(t: &mut BTreeMap<String, String>) {
    let version = t["build"].split(':').next().unwrap().to_owned();
    t.insert("build".into(), version);
}

/// `server_tags` as the fixture records them: without `unsu` and `unsu_log`, the `id` masked, `build` cut.
fn as_recorded(mut t: BTreeMap<String, String>) -> BTreeMap<String, String> {
    assert_eq!(
        t.remove(UNSU_TAG).as_deref(),
        Some(env!("CARGO_PKG_VERSION"))
    );
    t.remove(LOG_TAG);
    t.insert("id".into(), "<node-id>".into());
    cut_build(&mut t);
    t
}

// req: WIRE-008
#[test]
fn server_tags_match_the_lan_server_fixture() {
    let dir = tempfile::tempdir().unwrap();
    let c = cfg(
        dir.path(),
        1,
        "datacenter = \"dc1\"\nbootstrap_expect = 1\n",
    );
    let tags = server_tags(&c, node_id(1), false);
    assert_eq!(tags["id"], node_id(1).to_string());
    assert_eq!(as_recorded(tags), fixture_tags(LAN_TAGS));
}

// req: WIRE-008
#[test]
fn wan_tags_are_the_lan_tags_without_wan_join_port() {
    let dir = tempfile::tempdir().unwrap();
    let c = cfg(
        dir.path(),
        1,
        "datacenter = \"dc1\"\nbootstrap_expect = 1\n",
    );
    let tags = as_recorded(server_tags(&c, node_id(1), true));
    assert_eq!(tags, fixture_tags(WAN_TAGS));
    assert!(!tags.contains_key("wan_join_port"));
}

// req: WIRE-008, RFT-004
#[test]
fn expect_tag_follows_bootstrap_expect() {
    let dir = tempfile::tempdir().unwrap();
    let tags = |extra: &str| server_tags(&cfg(dir.path(), 1, extra), node_id(1), false);
    let three = tags("bootstrap_expect = 3\n");
    assert_eq!(three.get("expect").map(String::as_str), Some("3"));
    assert!(!three.contains_key("bootstrap"));
    for extra in ["bootstrap_expect = 1\n", "bootstrap = true\n"] {
        let t = tags(extra);
        assert_eq!(t.get("bootstrap").map(String::as_str), Some("1"), "{extra}");
        assert!(!t.contains_key("expect"), "{extra}");
    }
}

// req: ARC-1
#[test]
fn dev_gossip_timings_follow_config_9_5() {
    for t in [lan_timings(true), wan_timings(true)] {
        let ms = Duration::from_millis(100); // config.md §9.5
        assert_eq!(
            (t.gossip_interval, t.probe_interval, t.probe_timeout),
            (ms, ms, ms)
        );
        assert_eq!(t.suspicion_mult, 3);
    }
    assert_eq!(lan_timings(false).probe_interval, Duration::from_secs(1)); // gossip.md §9.1
    assert_eq!(wan_timings(false).probe_interval, Duration::from_secs(5)); // gossip.md §9.1
}

// req: SEC-002
#[test]
fn bad_encrypt_key_size_refuses_start() {
    let dir = tempfile::tempdir().unwrap();
    let c = cfg(dir.path(), 1, &format!("encrypt = \"{SHORT_KEY}\"\n"));
    let e = gossip_options(&c, node_id(1), [192, 0, 2, 1].into()).unwrap_err();
    assert_eq!(
        e.to_string(),
        "Failed to configure keyring: Invalid key: key size must be 16, 24 or 32 bytes" // config.md §9.8
    );
}

// req: SEC-004
#[test]
fn gossip_options_never_show_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let k1 = key(1);
    let c = cfg(dir.path(), 1, &format!("encrypt = \"{k1}\"\n"));
    let opts = gossip_options(&c, node_id(1), [192, 0, 2, 1].into()).unwrap();
    let shown = format!("{opts:?}");
    assert!(!shown.contains(&k1));
    assert!(!shown.contains("unsu-test-key"));
    assert!(!shown.contains(&byte_list(b"unsu-test-key")));
    assert!(shown.contains("SecretKey(<redacted>)"), "{shown}");
    for (k, bytes) in [(SHORT_KEY, &b"unsu"[..]), ODD_KEY] {
        let c = cfg(dir.path(), 1, &format!("encrypt = \"{k}\"\n"));
        let e = gossip_options(&c, node_id(1), [192, 0, 2, 1].into()).unwrap_err();
        for text in [e.to_string(), format!("{e:?}")] {
            assert!(!text.contains(k), "{text}");
            assert!(
                !text.contains(std::str::from_utf8(bytes).unwrap()),
                "{text}"
            );
            assert!(!text.contains(&byte_list(bytes)), "{text}");
        }
    }
}

// req: SEC-002
#[test]
fn lan_and_wan_keyrings_are_separate() {
    let dir = tempfile::tempdir().unwrap();
    let c = cfg(dir.path(), 1, &format!("encrypt = \"{}\"\n", key(1)));
    let opts = gossip_options(&c, node_id(1), [192, 0, 2, 1].into()).unwrap();
    let ring = |p: &kiyome_gossip::PoolConfig| p.memberlist.framing.keyring.clone().unwrap();
    let (lan, wan) = (ring(&opts.lan), ring(opts.wan.as_ref().unwrap()));
    let k1 = SecretKey::from_base64(&key(1)).unwrap();
    let k2 = SecretKey::from_base64(&key(2)).unwrap();
    lan.install(k2.clone());
    assert_eq!(lan.list(), vec![k1.clone(), k2]);
    assert_eq!(wan.list(), vec![k1]);
}

/// `bytes` as `Debug` lists them, without brackets.
fn byte_list(bytes: &[u8]) -> String {
    let all: Vec<String> = bytes.iter().map(u8::to_string).collect();
    all.join(", ")
}

/// A join's result: the hosts reached, or the error text.
type Joined = std::result::Result<usize, String>;

/// What the gossip hosts share with the test client.
#[derive(Clone, Default)]
struct Hosts {
    up: Arc<Mutex<BTreeMap<usize, Node>>>,
    events: Arc<Mutex<BTreeMap<usize, Vec<GossipEvent>>>>,
    /// By joiner and target host.
    joins: Arc<Mutex<BTreeMap<(usize, usize), Joined>>>,
    /// Hosts that left and shut down.
    shut: Arc<Mutex<Vec<usize>>>,
}

impl Hosts {
    fn node(&self, i: usize) -> Option<Node> {
        self.up.lock().unwrap().get(&i).cloned()
    }

    /// The result of host `i`'s join of host `j`.
    fn joined(&self, i: usize, j: usize) -> Option<Joined> {
        self.joins.lock().unwrap().get(&(i, j)).cloned()
    }

    /// The alive members of host `i`'s LAN pool, or with `wan` its WAN pool, by name.
    fn alive(&self, i: usize, wan: bool) -> Vec<String> {
        let Some(m) = self.node(i) else {
            return Vec::new();
        };
        let pool = if wan { m.wan().unwrap() } else { m.lan() };
        pool.members()
            .into_iter()
            .filter(|m| m.status == MemberStatus::Alive)
            .map(|m| m.name)
            .collect()
    }
}

/// How a gossip host starts.
#[derive(Clone)]
struct Spec {
    i: usize,
    cfg: Arc<Config>,
    id: uuid::Uuid,
    tweak: fn(&mut GossipOptions),
    /// In order, `.2` seconds after the start, join host `.0` on port `.1` (`LAN` or `WAN`).
    joins: Vec<(usize, u16, u64)>,
    /// Leave both pools this many seconds after the start, then shut down.
    leave_at: Option<u64>,
}

impl Spec {
    fn new(i: usize, cfg: Arc<Config>) -> Self {
        Self {
            i,
            cfg,
            id: node_id(i),
            tweak: |_| {},
            joins: Vec::new(),
            leave_at: None,
        }
    }

    /// Joins host `j` on `port` 1 s after the start.
    fn join(mut self, j: usize, port: u16) -> Self {
        self.joins.push((j, port, 1));
        self
    }

    /// The last join waits until `secs` after the start.
    fn after(mut self, secs: u64) -> Self {
        if let Some(last) = self.joins.last_mut() {
            last.2 = secs;
        }
        self
    }
}

/// Runs host `s<i>`: both pools bound on `0.0.0.0` and advertised at the host's turmoil IP
/// (F2), on the harness's simulated-time `Env` (M4d-Q29); its LAN events go to `hosts`.
fn spawn(sim: &mut turmoil::Sim<'_>, hosts: &Hosts, spec: Spec) {
    let hosts = hosts.clone();
    sim.host(host(spec.i), move || {
        let (hosts, s) = (hosts.clone(), spec.clone());
        async move {
            let mut opts = gossip_options(&s.cfg, s.id, turmoil::lookup(host(s.i)))?;
            (s.tweak)(&mut opts);
            let bind = |port: u16| async move {
                Ok::<_, std::io::Error>((
                    turmoil::net::UdpSocket::bind(("0.0.0.0", port)).await?,
                    turmoil::net::TcpListener::bind(("0.0.0.0", port)).await?,
                ))
            };
            let lan = bind(LAN).await?;
            let wan = match opts.wan {
                Some(_) => Some(bind(WAN).await?),
                None => None,
            };
            let m = Membership::start(
                TurmoilTransport,
                lan,
                wan,
                opts,
                env(s.i),
                CancellationToken::new(),
            )
            .await?;
            let mut rx = m.subscribe();
            let m = Arc::new(m);
            hosts.up.lock().unwrap().insert(s.i, Arc::clone(&m));
            let start = tokio::time::Instant::now();
            for (j, port, secs) in s.joins {
                tokio::time::sleep_until(start + Duration::from_secs(secs)).await;
                let pool = if port == WAN {
                    m.wan().unwrap()
                } else {
                    m.lan()
                };
                let to = format!("{}:{port}", turmoil::lookup(host(j)));
                let r = pool.join(&[to]).await.map_err(|e| e.to_string());
                hosts.joins.lock().unwrap().insert((s.i, j), r);
            }
            if let Some(secs) = s.leave_at {
                tokio::time::sleep_until(start + Duration::from_secs(secs)).await;
                m.leave().await;
                hosts.up.lock().unwrap().remove(&s.i);
                let m = Arc::into_inner(m).unwrap();
                // A pool still shared is stopped without waiting for it.
                let wan = m.wan().cloned();
                assert!(!m.shutdown().await);
                drop(wan);
                hosts.shut.lock().unwrap().push(s.i);
                return Ok(());
            }
            loop {
                match rx.recv().await {
                    Ok(ev) => hosts
                        .events
                        .lock()
                        .unwrap()
                        .entry(s.i)
                        .or_default()
                        .push(ev),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return Ok(()),
                }
            }
        }
    });
}

// req: RFT-004, ARC-7
#[test]
fn two_servers_join_over_turmoil_and_see_server_tags() -> Result {
    let mut sim = sim(60);
    let hosts = Hosts::default();
    let dirs = [tempfile::tempdir()?, tempfile::tempdir()?];
    spawn(&mut sim, &hosts, Spec::new(1, cfg(dirs[0].path(), 1, "")));
    spawn(
        &mut sim,
        &hosts,
        Spec::new(2, cfg(dirs[1].path(), 2, "")).join(1, LAN),
    );
    let h = hosts.clone();
    sim.client("test", async move {
        within(Duration::from_secs(10), "both list the other", || {
            h.alive(1, false).len() == 2 && h.alive(2, false).len() == 2
        })
        .await?;
        for (i, other) in [(1, 2), (2, 1)] {
            let m = h.node(i).unwrap();
            let peer = m
                .lan()
                .members()
                .into_iter()
                .find(|m| m.name == host(other))
                .unwrap();
            assert_eq!(peer.status, MemberStatus::Alive);
            assert_eq!(peer.tags["role"], "consul"); // gossip.md §4
            assert_eq!(peer.tags["port"], "8300"); // gossip.md §4
            assert_eq!(peer.addr.ip(), turmoil::lookup(host(other)));
            let events = h.events.lock().unwrap()[&i].clone();
            assert!(
                events
                    .iter()
                    .any(|e| matches!(e, GossipEvent::Join(v) if v.name == host(other))),
                "{events:?}"
            );
        }
        assert_eq!(h.joined(2, 1), Some(Ok(1)));
        Ok(())
    });
    sim.run()
}

// req: AGT-002, ARC-7
#[test]
fn a_leaving_server_is_seen_left_and_lagged_events_are_dropped() -> Result {
    let mut sim = sim(60);
    let hosts = Hosts::default();
    let dirs = [tempfile::tempdir()?, tempfile::tempdir()?];
    spawn(&mut sim, &hosts, Spec::new(1, cfg(dirs[0].path(), 1, "")));
    let mut leaver = Spec::new(2, cfg(dirs[1].path(), 2, "")).join(1, LAN);
    leaver.leave_at = Some(5);
    spawn(&mut sim, &hosts, leaver);
    let h = hosts.clone();
    sim.client("test", async move {
        within(Duration::from_secs(3), "s1 lists s2", || {
            h.alive(1, false).len() == 2
        })
        .await?;
        let s1 = h.node(1).unwrap();
        // The pump drops s2's leave, as if s1's subscribers lagged.
        s1.drop_next_events(1);
        within(Duration::from_secs(20), "s2 left and shut down", || {
            h.shut.lock().unwrap().contains(&2)
                && s1
                    .lan()
                    .members()
                    .iter()
                    .any(|m| m.name == host(2) && m.status == MemberStatus::Left)
        })
        .await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        let seen = |h: &Hosts| h.events.lock().unwrap()[&1].clone();
        assert!(
            !seen(&h).iter().any(|e| matches!(e, GossipEvent::Leave(_))),
            "{:?}",
            seen(&h)
        );
        let user = GossipEvent::User {
            name: "test".into(),
            payload: b"hook".to_vec(),
            ltime: 7,
        };
        s1.inject(user.clone());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(seen(&h).last(), Some(&user));
        Ok(())
    });
    let logs = capture::Logs::default();
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    let dropped: Vec<String> = logs
        .lines()
        .into_iter()
        .filter(|l| l.contains("event dropped"))
        .collect();
    assert_eq!(dropped.len(), 1, "{dropped:?}");
    assert!(dropped[0].contains("lagged=1"), "{dropped:?}");
    Ok(())
}

/// A server s2 that is in both pools of s1, leaves and starts again at its address without a join,
/// with `rejoin_after_leave` `before` the leave and `after` it: whom it then lists in the LAN and in
/// the WAN.
fn back_after_a_leave(before: bool, after: bool) -> Result<[Vec<String>; 2]> {
    let dirs = [tempfile::tempdir()?, tempfile::tempdir()?];
    let s2 = |on: bool| cfg(dirs[1].path(), 2, &format!("rejoin_after_leave = {on}"));
    let mut sim1 = sim(60);
    let hosts = Hosts::default();
    spawn(&mut sim1, &hosts, Spec::new(1, cfg(dirs[0].path(), 1, "")));
    let mut leaver = Spec::new(2, s2(before)).join(1, LAN).join(1, WAN);
    leaver.leave_at = Some(5);
    spawn(&mut sim1, &hosts, leaver);
    let h = hosts.clone();
    sim1.client("test", async move {
        let both = || [false, true].map(|wan| h.alive(1, wan).len()) == [2, 2];
        within(Duration::from_secs(4), "s2 in both pools", both).await?;
        let left = || h.shut.lock().unwrap().contains(&2);
        within(Duration::from_secs(20), "s2 left", left).await
    });
    sim1.run()?;
    drop((sim1, hosts));

    let mut sim2 = sim(60);
    let hosts = Hosts::default();
    spawn(&mut sim2, &hosts, Spec::new(1, cfg(dirs[0].path(), 1, "")));
    spawn(&mut sim2, &hosts, Spec::new(2, s2(after)));
    let h = hosts.clone();
    sim2.client("test", async move {
        tokio::time::sleep(Duration::from_secs(20)).await;
        Ok(())
    });
    sim2.run()?;
    Ok([false, true].map(|wan| h.alive(2, wan)))
}

// req: AGT-002
#[test]
fn rejoin_after_leave_counts_at_the_start_and_for_both_pools() -> Result {
    // agent.md §9.1
    let wan = |i: usize| format!("{}.dc1", host(i));
    let back = back_after_a_leave(false, true)?;
    assert_eq!(back, [vec![host(1), host(2)], vec![wan(1), wan(2)]]);
    let alone = back_after_a_leave(true, false)?;
    assert_eq!(alone, [vec![host(2)], vec![wan(2)]]);
    Ok(())
}

// req: SEC-002
#[test]
fn keyring_queries_need_both_checks_and_a_snapshot() {
    // ruling: M13-Q19c
    let dir = tempfile::tempdir().unwrap();
    for (more, has_dir, want) in [
        ("", true, true),
        ("encrypt_verify_incoming = false", true, false),
        ("encrypt_verify_outgoing = false", true, false),
        ("", false, false),
    ] {
        let hcl = format!("encrypt = \"{}\"\n{more}\n", key(1));
        let mut c = (*cfg(dir.path(), 1, &hcl)).clone();
        if !has_dir {
            c.data_dir = None;
        }
        let opts = gossip_options(&c, node_id(1), [192, 0, 2, 1].into()).unwrap();
        let on = [opts.lan.key_queries, opts.wan.unwrap().key_queries];
        assert_eq!(on, [want; 2], "{more:?} {has_dir}");
    }
}

// req: ARC-7
#[test]
fn wan_sockets_and_wan_options_go_together() -> Result {
    let mut sim = sim(10);
    let dir = tempfile::tempdir()?;
    let c = cfg(dir.path(), 1, "");
    sim.client(host(1), async move {
        let sockets = |port: u16| async move {
            (
                turmoil::net::UdpSocket::bind(("0.0.0.0", port))
                    .await
                    .unwrap(),
                turmoil::net::TcpListener::bind(("0.0.0.0", port))
                    .await
                    .unwrap(),
            )
        };
        let ip = turmoil::lookup(host(1));
        let mut opts = gossip_options(&c, node_id(1), ip)?;
        opts.wan = None;
        let lan = sockets(LAN).await;
        let wan = Some(sockets(WAN).await);
        let r = Membership::start(
            TurmoilTransport,
            lan,
            wan,
            opts,
            env(1),
            CancellationToken::new(),
        )
        .await;
        assert!(matches!(r, Err(unsu_server::StartError::Gossip(_))));
        let opts = gossip_options(&c, node_id(1), ip)?;
        let lan = sockets(LAN + 100).await;
        let r = Membership::start(
            TurmoilTransport,
            lan,
            None,
            opts,
            env(1),
            CancellationToken::new(),
        )
        .await;
        assert!(matches!(r, Err(unsu_server::StartError::Gossip(_))));
        Ok(())
    });
    sim.run()
}

// req: SEC-004
#[test]
fn keyring_file_is_written_owner_only() -> Result {
    let mut sim = sim(30);
    let hosts = Hosts::default();
    let dir = tempfile::tempdir()?;
    let c = cfg(dir.path(), 1, &format!("encrypt = \"{}\"\n", key(1)));
    spawn(&mut sim, &hosts, Spec::new(1, c));
    let h = hosts.clone();
    sim.client("test", async move {
        within(Duration::from_secs(5), "start", || h.node(1).is_some()).await?;
        Ok(())
    });
    sim.run()?;
    let serf = dir.path().join("serf");
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&serf), 0o700); // config.md §9.6
    for file in ["local.keyring", "remote.keyring"] {
        let path = serf.join(file);
        assert_eq!(
            std::fs::read_to_string(&path)?,
            first_keyring_file(),
            "{file}"
        );
        assert_eq!(mode(&path), 0o600, "{file}"); // config.md §9.6
    }
    let up = hosts.node(1).unwrap();
    let k1 = SecretKey::from_base64(&key(1)).unwrap();
    assert_eq!(up.lan().keyring().list(), vec![k1.clone()]);
    assert_eq!(up.wan().unwrap().keyring().list(), vec![k1]);
    Ok(())
}

// req: SEC-002
#[test]
fn keyring_file_wins_over_a_new_encrypt_key() -> Result {
    let dir = tempfile::tempdir()?;
    let serf = dir.path().join("serf");
    std::fs::create_dir(&serf)?;
    std::fs::set_permissions(&serf, std::fs::Permissions::from_mode(0o755))?;
    for file in ["local.keyring", "remote.keyring"] {
        std::fs::write(serf.join(file), first_keyring_file())?;
    }
    let mut sim = sim(30);
    let hosts = Hosts::default();
    let c = cfg(dir.path(), 1, &format!("encrypt = \"{}\"\n", key(2)));
    spawn(&mut sim, &hosts, Spec::new(1, c));
    let h = hosts.clone();
    sim.client("test", async move {
        within(Duration::from_secs(5), "start", || h.node(1).is_some()).await?;
        Ok(())
    });
    let logs = capture::Logs::default();
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    let up = hosts.node(1).unwrap();
    let k1 = SecretKey::from_base64(&key(1)).unwrap();
    assert_eq!(up.lan().keyring().list(), vec![k1.clone()]);
    assert_eq!(up.wan().unwrap().keyring().list(), vec![k1]);
    for pool in ["LAN", "WAN"] {
        let n = logs
            .lines()
            .iter()
            .filter(|l| l.contains(NO_KEY_TEXT) && l.contains(&format!("keyring={pool}")))
            .count();
        assert_eq!(n, 1, "keyring={pool}: {:?}", logs.lines());
    }
    for file in ["local.keyring", "remote.keyring"] {
        assert_eq!(
            std::fs::read_to_string(serf.join(file))?,
            first_keyring_file()
        );
    }
    // A wider `serf/` is tightened (config.md §9.6).
    assert_eq!(
        std::fs::metadata(&serf)?.permissions().mode() & 0o777,
        0o700
    );
    Ok(())
}

// req: SEC-004
#[test]
fn encrypted_pool_refuses_a_plaintext_member() -> Result {
    let mut sim = sim(60);
    let hosts = Hosts::default();
    let dirs = [tempfile::tempdir()?, tempfile::tempdir()?];
    let keyed = format!("encrypt = \"{}\"\nencrypt_verify_incoming = true\n", key(1));
    spawn(
        &mut sim,
        &hosts,
        Spec::new(1, cfg(dirs[0].path(), 1, &keyed)),
    );
    spawn(
        &mut sim,
        &hosts,
        Spec::new(2, cfg(dirs[1].path(), 2, "")).join(1, LAN),
    );
    let h = hosts.clone();
    sim.client("test", async move {
        within(Duration::from_secs(5), "the join to end", || {
            h.joined(2, 1).is_some()
        })
        .await?;
        assert!(h.joined(2, 1).unwrap().is_err(), "{:?}", h.joined(2, 1));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(h.alive(1, false), vec![host(1)]);
        assert_eq!(h.alive(2, false), vec![host(2)]);
        Ok(())
    });
    sim.run()
}

// req: WIRE-001
#[test]
fn lan_merge_refuses_another_datacenter_and_a_taken_id() -> Result {
    let mut sim = sim(60);
    let hosts = Hosts::default();
    let dirs: Vec<_> = (0..7).map(|_| tempfile::tempdir().unwrap()).collect();
    let c = |i: usize, extra: &str| cfg(dirs[i - 1].path(), i, extra);
    // s1 joins each refused member in turn, once s2 is in: the merge check is the joiner's
    // (a listener replies before it merges, gossip.md §10.10).
    let s1 = Spec::new(1, c(1, ""))
        .join(3, LAN)
        .after(3)
        .join(4, LAN)
        .after(3)
        .join(5, LAN)
        .after(3);
    spawn(&mut sim, &hosts, s1);
    spawn(&mut sim, &hosts, Spec::new(2, c(2, "")).join(1, LAN));
    // Another datacenter.
    spawn(
        &mut sim,
        &hosts,
        Spec::new(3, c(3, "datacenter = \"dc2\"\n")),
    );
    // s2's node ID under another name.
    let mut taken = Spec::new(4, c(4, ""));
    taken.id = node_id(2);
    spawn(&mut sim, &hosts, taken);
    // A network segment (gossip.md §2).
    let mut segment = Spec::new(5, c(5, ""));
    segment.tweak = |o| {
        o.lan.serf.tags.insert("segment".into(), "a".into());
    };
    spawn(&mut sim, &hosts, segment);
    // Joiners that check nothing themselves, as a node without unsu's rules: s1 refuses them
    // as listener only, so their joins succeed and s1 must still never list them.
    let unchecked = |o: &mut GossipOptions| o.lan.merge_check = None;
    let mut dc2 = Spec::new(6, c(6, "datacenter = \"dc2\"\n"))
        .join(1, LAN)
        .after(5);
    dc2.tweak = unchecked;
    spawn(&mut sim, &hosts, dc2);
    let mut taken_joiner = Spec::new(7, c(7, "")).join(1, LAN).after(5);
    taken_joiner.id = node_id(2);
    taken_joiner.tweak = unchecked;
    spawn(&mut sim, &hosts, taken_joiner);
    let h = hosts.clone();
    sim.client("test", async move {
        within(Duration::from_secs(10), "every join to end", || {
            h.joined(1, 5).is_some() && h.joined(6, 1).is_some() && h.joined(7, 1).is_some()
        })
        .await?;
        assert_eq!(h.joined(2, 1), Some(Ok(1)));
        for j in 3..=5 {
            let refused = h.joined(1, j).unwrap().unwrap_err();
            assert!(refused.contains(&format!("member s{j} ")), "{refused}");
        }
        assert_eq!(h.joined(6, 1), Some(Ok(1)));
        assert_eq!(h.joined(7, 1), Some(Ok(1)));
        // s5, s6 and s7 learned s1 and s2 and gossip to them: their `alive`s are refused too.
        let s1 = h.node(1).unwrap();
        for _ in 0..100 {
            let names: Vec<String> = s1.lan().members().into_iter().map(|m| m.name).collect();
            for j in 3..=7 {
                assert!(!names.contains(&host(j)), "s1 lists s{j}: {names:?}");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        for i in [1, 2] {
            let mut seen = h.alive(i, false);
            seen.sort();
            assert_eq!(seen, vec![host(1), host(2)], "s{i}");
        }
        Ok(())
    });
    sim.run()
}

// req: WIRE-001
#[test]
fn a_renamed_member_joins_at_once_after_its_old_name_left() -> Result {
    // server.md §5.6 (NI-A): the same node ID under another name. s1 still names the old one, as
    // left, to a joiner (gossip.md §13.8).
    let mut sim = sim(60);
    let hosts = Hosts::default();
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let c = |i: usize| cfg(dirs[i - 1].path(), i, "");
    spawn(&mut sim, &hosts, Spec::new(1, c(1)));
    let mut old = Spec::new(2, c(2)).join(1, LAN);
    old.leave_at = Some(3);
    spawn(&mut sim, &hosts, old);
    // One join, once the old name has left; its result is the first one.
    let mut new = Spec::new(3, c(3)).join(1, LAN).after(15);
    new.id = node_id(2);
    spawn(&mut sim, &hosts, new);
    let h = hosts.clone();
    sim.client("test", async move {
        tokio::time::sleep(Duration::from_secs(14)).await;
        assert_eq!(*h.shut.lock().unwrap(), vec![2]);
        within(Duration::from_secs(5), "the join to end", || {
            h.joined(3, 1).is_some()
        })
        .await?;
        assert_eq!(h.joined(3, 1), Some(Ok(1)));
        within(Duration::from_secs(5), "s1 lists the new name", || {
            h.alive(1, false) == vec![host(1), host(3)]
        })
        .await?;
        let members = h.node(1).unwrap().lan().members();
        let old = members.iter().find(|m| m.name == host(2));
        assert_eq!(old.map(|m| m.status), Some(MemberStatus::Left));
        Ok(())
    });
    sim.run()
}

// req: WIRE-003
#[test]
fn wan_merge_refuses_a_client() -> Result {
    let mut sim = sim(60);
    let hosts = Hosts::default();
    let dirs = [tempfile::tempdir()?, tempfile::tempdir()?];
    spawn(
        &mut sim,
        &hosts,
        Spec::new(1, cfg(dirs[0].path(), 1, "")).join(2, WAN),
    );
    let mut client = Spec::new(2, cfg(dirs[1].path(), 2, ""));
    client.tweak = |o| {
        let wan = o.wan.as_mut().unwrap();
        wan.serf.tags.insert("role".into(), "node".into()); // gossip.md §4: a client
    };
    spawn(&mut sim, &hosts, client);
    let h = hosts.clone();
    sim.client("test", async move {
        within(Duration::from_secs(10), "the join to end", || {
            h.joined(1, 2).is_some()
        })
        .await?;
        let refused = h.joined(1, 2).unwrap().unwrap_err();
        assert!(
            refused.contains("Member 's2.dc1' is not a server"),
            "{refused}"
        ); // gossip.md §2
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(h.alive(1, true), vec!["s1.dc1".to_owned()]);
        Ok(())
    });
    sim.run()
}
