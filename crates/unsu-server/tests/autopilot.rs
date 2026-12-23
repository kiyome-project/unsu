//! `Status.RaftStats`, the health loop behind `Operator.ServerHealth` and
//! `Operator.AutopilotState`, and the default autopilot configuration (`rpc.md` §9.16 m, §9.17 w,
//! §9.19; `server.md` §9.1 to §9.3; `http-api.md` §7.4; rulings M4d-Q52 to Q54, Q62).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::collections::BTreeMap;
use std::time::Duration;

use kiyome_codec::Value;
use support::{
    Cluster, NodeOpts, Opts, PORT, Result, addr, enc, host, node_uuid, rpc, sim, transfer_leader,
    wait_until,
};
use tokio::time::Instant;
use unsu_structs::go::GoTime;
use unsu_structs::go::duration::parse_go;
use unsu_structs::{
    AutopilotConfig, AutopilotHealthReply, AutopilotServerHealth, AutopilotStateReply,
    DCSpecificRequest, RaftStats,
};

/// `server.md` §10: the health interval.
const INTERVAL: Duration = Duration::from_secs(2);
const SECOND: i64 = 1_000_000_000;

fn de<T: serde::de::DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

fn dc(stale: bool) -> Vec<u8> {
    enc(&DCSpecificRequest {
        allow_stale: stale,
        ..DCSpecificRequest::default()
    })
}

/// Host `h`'s server ID.
fn id(h: usize) -> String {
    node_uuid(h).to_string()
}

/// Host `h`'s RPC address, its turmoil IP.
fn ip(h: usize) -> String {
    format!("{}:{PORT}", turmoil::lookup(host(h)))
}

fn three(hcl: &str) -> NodeOpts {
    NodeOpts {
        n: 3,
        hcl: hcl.to_owned(),
        ..NodeOpts::default()
    }
}

/// The `reply body hex` lines of a run file of `fixtures/server/`, decoded.
fn recorded(run: &str) -> Vec<Vec<u8>> {
    let path = format!("{}/../../fixtures/server/{run}", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(path).unwrap();
    text.lines()
        .filter_map(|l| l.strip_prefix("reply body hex "))
        .map(|h| {
            (0..h.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap())
                .collect()
        })
        .collect()
}

/// The keys of a map value, in wire order.
fn keys(v: &Value) -> Vec<&str> {
    match v {
        Value::Map(pairs) => pairs.iter().map(|(k, _)| k.as_str().unwrap()).collect(),
        other => panic!("not a map: {other:?}"),
    }
}

/// Waits for a leader and the same state everywhere; the leader and the followers.
async fn up(c: &Cluster) -> Result<(usize, Vec<usize>)> {
    c.started().await?;
    let leader = c.wait_leader(&c.all()).await?;
    c.converged(&c.all()).await?;
    let followers = c.all().into_iter().filter(|i| *i != leader).collect();
    Ok((leader, followers))
}

/// `Operator.ServerHealth` on host `i`, decoded and as a generic value.
async fn health(i: usize, stale: bool) -> Result<(AutopilotHealthReply, Value)> {
    let body = rpc(&addr(i), "Operator.ServerHealth", &dc(stale)).await?;
    Ok((de(&body), de(&body)))
}

/// Asks host `i` every 100 ms until its reply satisfies `cond`, for at most `limit`.
async fn health_until(
    i: usize,
    stale: bool,
    limit: Duration,
    cond: impl Fn(&AutopilotHealthReply) -> bool,
) -> Result<(AutopilotHealthReply, Value)> {
    let end = Instant::now() + limit;
    loop {
        if let Ok(reply) = health(i, stale).await
            && cond(&reply.0)
        {
            return Ok(reply);
        }
        if Instant::now() >= end {
            return Err(format!("s{i}: health not within {limit:?}").into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// All `n` servers listed and healthy.
fn all_healthy(n: usize) -> impl Fn(&AutopilotHealthReply) -> bool {
    move |r| r.healthy && r.servers.as_ref().is_some_and(|s| s.len() == n)
}

fn entry_of(reply: &AutopilotHealthReply, h: usize) -> &AutopilotServerHealth {
    let servers = reply.servers.as_ref().unwrap();
    servers.iter().find(|s| s.id == id(h)).unwrap()
}

/// rpc.md §9.17 w: the twelve keys of an `Operator.ServerHealth` entry.
const HEALTH_KEYS: [&str; 12] = [
    "Address",
    "Healthy",
    "ID",
    "LastContact",
    "LastIndex",
    "LastTerm",
    "Leader",
    "Name",
    "SerfStatus",
    "StableSince",
    "Version",
    "Voter",
];

/// rpc.md §9.19: the reply map, its keys in this order.
fn stats_body(contact: &str, index: u8, term: u8) -> Vec<u8> {
    assert!(index < 0x80 && term < 0x80 && contact.len() < 32);
    let mut b = vec![0x83, 0xab];
    b.extend_from_slice(b"LastContact");
    b.push(0xa0 | u8::try_from(contact.len()).unwrap());
    b.extend_from_slice(contact.as_bytes());
    b.push(0xa9);
    b.extend_from_slice(b"LastIndex");
    b.push(index);
    b.push(0xa8);
    b.extend_from_slice(b"LastTerm");
    b.push(term);
    b
}

// req: WIRE-004, RFT-005
#[test]
fn raft_stats_reply_matches_section_9_19() {
    let mut sim = sim(60);
    // The method needs no gossip.
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let (index, term) = {
            let s = c.server(leader).unwrap();
            let m = s.metrics();
            let m = m.borrow();
            (m.last_log_index.unwrap(), m.current_term)
        };
        // rpc.md §9.19: `LastContact` "0" on the leader, the keys in this order.
        let body = rpc(&addr(leader), "Status.RaftStats", &[0xc0]).await?;
        let (index, term) = (u8::try_from(index)?, u8::try_from(term)?);
        assert_eq!(body, stats_body("0", index, term));
        let other = enc(&DCSpecificRequest {
            datacenter: "other".into(),
            ..DCSpecificRequest::default()
        });
        let local = enc(&DCSpecificRequest {
            datacenter: "dc1".into(),
            ..DCSpecificRequest::default()
        });
        for f in followers {
            // Every body is answered with an empty `Error`, locally, with the follower's own
            // figures: a Go duration, not the leader's "0" (ruling M4d-Q52).
            for b in [&[0xc0][..], &[0x80], &other, &local] {
                let body = rpc(&addr(f), "Status.RaftStats", b).await?;
                let raw: Value = de(&body);
                assert_eq!(keys(&raw), ["LastContact", "LastIndex", "LastTerm"]);
                let stats: RaftStats = de(&body);
                assert_ne!(stats.last_contact, "0");
                assert!(parse_go(&stats.last_contact).is_some(), "{stats:?}");
                assert_eq!(stats.last_term, u64::from(term));
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, RFT-005
#[test]
fn never_contacted_server_reports_never() {
    let mut sim = sim(30);
    let c = Cluster::start(
        &mut sim,
        1,
        &Opts {
            no_bootstrap: true,
            ..Opts::default()
        },
    );
    sim.client("test", async move {
        c.started().await?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        // rpc.md §9.19 (M4d-2 item a, run a-2): the lone server's reply, byte for byte.
        let solo = recorded("m4d2/logs/a-2.txt").remove(0);
        for body in [&[0xc0][..], &[0x80]] {
            assert_eq!(rpc(&addr(1), "Status.RaftStats", body).await?, solo);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, RFT-005
#[test]
fn server_health_matches_section_9_17_w() {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three(""));
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        let (reply, raw) = health_until(leader, false, 4 * INTERVAL, all_healthy(3)).await?;
        // rpc.md §9.17 w, §5.1: these keys only, no query meta.
        assert_eq!(keys(&raw), ["FailureTolerance", "Healthy", "Servers"]);
        assert_eq!((reply.failure_tolerance, reply.healthy), (1, true));
        let Some(Value::Array(entries)) = raw.get("Servers") else {
            panic!("{raw:?}")
        };
        assert_eq!(entries.len(), 3);
        for e in entries {
            assert_eq!(keys(e), HEALTH_KEYS);
            // rpc.md §9.17 w: the 15-byte binary time with zone bytes `00 00`.
            let Some(Value::Raw(since)) = e.get("StableSince") else {
                panic!("{e:?}")
            };
            assert_eq!(since.len(), 15);
            assert_eq!(since[13..], [0, 0]);
        }
        for h in c.all() {
            let s = entry_of(&reply, h);
            // rpc.md §9.17 w: SerfStatus 1 for alive; ruling M4c-Q137: OQ-03's version.
            assert_eq!((s.serf_status, s.version.as_str()), (1, "2.1.1"));
            assert!(s.voter && s.healthy, "{s:?}");
            assert_eq!(s.address, ip(h));
            assert_eq!(s.leader, h == leader);
            // ruling M4d-Q53: each server's member name.
            assert_eq!(s.name, host(h));
            if h != leader {
                // Its own figures, from its reply: a contact within the threshold.
                assert!((1..=SECOND / 5).contains(&s.last_contact), "{s:?}");
            }
        }
        assert_eq!(entry_of(&reply, leader).last_contact, 0);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, RFT-005
#[test]
fn autopilot_state_matches_section_9_16_m() {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three(""));
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        health_until(leader, false, 4 * INTERVAL, all_healthy(3)).await?;
        let body = rpc(&addr(leader), "Operator.AutopilotState", &dc(false)).await?;
        let raw: Value = de(&body);
        let reply: AutopilotStateReply = de(&body);
        // rpc.md §9.16 m: six keys, `Ext` nil.
        assert_eq!(
            keys(&raw),
            [
                "Ext",
                "FailureTolerance",
                "Healthy",
                "Leader",
                "Servers",
                "Voters"
            ]
        );
        assert_eq!(raw.get("Ext"), Some(&Value::Nil));
        assert_eq!((reply.failure_tolerance, reply.healthy), (1, true));
        assert_eq!(reply.leader, id(leader));
        // rpc.md §9.17 w: the leader first.
        let voters = reply.voters.unwrap();
        assert_eq!(voters.len(), 3);
        assert_eq!(voters[0], id(leader));
        let servers = reply.servers.unwrap();
        assert_eq!(servers.len(), 3);
        for h in c.all() {
            let s = &servers[&id(h)];
            let state = if h == leader { "leader" } else { "voter" };
            assert_eq!(s.state, state);
            let info = &s.server;
            assert_eq!(
                (info.id.as_str(), info.address.as_str()),
                (id(h).as_str(), ip(h).as_str())
            );
            assert_eq!(info.is_leader, h == leader);
            assert_eq!(info.name, host(h));
            let meta = info.meta.as_ref().unwrap();
            assert_eq!(meta.len(), 2);
            assert_eq!(meta["consul-network-segment"], "");
            assert_eq!(meta["consul-version"], "2.1.1");
            assert_eq!(
                (
                    info.node_status.as_str(),
                    info.node_type.as_str(),
                    info.raft_version
                ),
                ("alive", "voter", 3)
            );
            assert_eq!(info.version, "2.1.1");
            assert!(s.health.healthy);
        }
        assert_eq!(servers[&id(leader)].stats.last_contact, 0);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005
#[test]
fn server_health_counts_failure_tolerance() {
    let mut sim = sim(90);
    let c = Cluster::start_nodes(&mut sim, &three(""));
    let cc = c.clone();
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        health_until(leader, false, 4 * INTERVAL, all_healthy(3)).await?;
        // server.md §9.2: a crashed server is unhealthy; §9.3: 2 healthy voters of 3 leave no
        // tolerance.
        c.crash(followers[0]);
        let (reply, _) = health_until(leader, false, 30 * INTERVAL, |r| {
            r.servers
                .iter()
                .flatten()
                .any(|s| s.id == id(followers[0]) && !s.healthy)
        })
        .await?;
        assert!(entry_of(&reply, followers[1]).healthy);
        assert!(entry_of(&reply, leader).healthy);
        assert_eq!((reply.healthy, reply.failure_tolerance), (false, 0));
        Ok(())
    });
    cc.run(&mut sim);

    let mut sim = support::sim(60);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 1,
            ..NodeOpts::default()
        },
    );
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        // server.md §9.3: 1 healthy voter of 1, quorum 1. A pool of its own: `rpc`'s outlives
        // the first simulation.
        let end = Instant::now() + 4 * INTERVAL;
        loop {
            let reply: AutopilotHealthReply =
                support::call(&addr(1), "Operator.ServerHealth").await;
            if reply.healthy {
                assert_eq!(reply.failure_tolerance, 0);
                assert_eq!(reply.servers.unwrap().len(), 1);
                break;
            }
            assert!(Instant::now() < end, "{reply:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, RFT-005
#[test]
fn stale_server_health_on_a_follower_is_its_own() {
    let mut sim = sim(90);
    let c = Cluster::start_nodes(&mut sim, &three(""));
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let (f, g) = (followers[0], followers[1]);
        health_until(f, true, 4 * INTERVAL, all_healthy(3)).await?;
        // rpc.md §9.17 w: a default call on a follower is the leader's reply.
        let (on_leader, _) = health(leader, false).await?;
        let (forwarded, _) = health(f, false).await?;
        let flags = |r: &AutopilotHealthReply| {
            let leads: Vec<bool> = c.all().iter().map(|h| entry_of(r, *h).leader).collect();
            (r.failure_tolerance, leads)
        };
        assert_eq!(flags(&forwarded), flags(&on_leader));
        // ruling M4d-Q53: a stale call is answered from the follower's own loop. Cut it off
        // from the other follower only: Raft goes through the leader, so only its polls fail.
        turmoil::partition(host(f), host(g));
        let (stale, _) = health_until(f, true, 4 * INTERVAL, |r| !r.healthy).await?;
        let (default, _) = health(f, false).await?;
        turmoil::repair(host(f), host(g));
        assert!(!entry_of(&stale, g).healthy, "{stale:?}");
        assert_eq!(entry_of(&stale, g).last_contact, 0);
        assert!(entry_of(&stale, f).healthy && entry_of(&stale, leader).healthy);
        assert!(entry_of(&stale, leader).leader);
        // The leader polls g as before.
        assert!(
            default.healthy && entry_of(&default, g).healthy,
            "{default:?}"
        );
        for h in c.all() {
            assert_eq!(entry_of(&stale, h).name, host(h));
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005
#[test]
fn failed_server_is_unhealthy_by_serf_status() {
    let mut sim = sim(90);
    let c = Cluster::start_nodes(
        &mut sim,
        &three("autopilot {\n  cleanup_dead_servers = false\n}"),
    );
    let cc = c.clone();
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        health_until(leader, false, 4 * INTERVAL, all_healthy(3)).await?;
        let dead = if leader == 3 { 2 } else { 3 };
        c.crash(dead);
        // server.md §9.2 (E3a, AP3): once Serf marks it failed, `SerfStatus` 4 (gossip.md
        // §13.1).
        let (reply, _) = health_until(leader, false, Duration::from_secs(30), |r| {
            r.servers
                .iter()
                .flatten()
                .any(|s| s.id == id(dead) && s.serf_status == 4)
        })
        .await?;
        assert!(!entry_of(&reply, dead).healthy);
        assert_eq!((reply.healthy, reply.failure_tolerance), (false, 0));
        // http-api.md §7.4 (M4d-2 item c): `NodeStatus` failed, the voter role kept.
        let body = rpc(&addr(leader), "Operator.AutopilotState", &dc(false)).await?;
        let state: AutopilotStateReply = de(&body);
        let s = &state.servers.unwrap()[&id(dead)];
        assert_eq!(
            (s.server.node_status.as_str(), s.state.as_str()),
            ("failed", "voter")
        );
        assert!(state.voters.unwrap().contains(&id(dead)));
        Ok(())
    });
    cc.run(&mut sim);
}

/// Each server's `Healthy` and `StableSince` in a reply, by ID.
fn stable(reply: &AutopilotHealthReply) -> BTreeMap<String, (bool, GoTime)> {
    let servers = reply.servers.as_ref().unwrap();
    servers
        .iter()
        .map(|s| (s.id.clone(), (s.healthy, s.stable_since)))
        .collect()
}

// req: RFT-005, ARC-7
#[test]
fn stable_since_survives_a_leader_change() {
    let mut sim = sim(90);
    let c = Cluster::start_nodes(&mut sim, &three(""));
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let f = followers[0];
        health_until(f, true, 4 * INTERVAL, all_healthy(3)).await?;
        // Read more often than the loop ticks, so every tick's answer is seen.
        let (done, mut stop) = tokio::sync::watch::channel(false);
        let reader = tokio::spawn(async move {
            let mut reads = Vec::new();
            while !*stop.borrow_and_update() {
                if let Ok((reply, _)) = health(f, true).await {
                    reads.push(stable(&reply));
                }
                let _ = tokio::time::timeout(INTERVAL / 8, stop.changed()).await;
            }
            reads
        });
        tokio::time::sleep(2 * INTERVAL).await;
        transfer_leader(leader).await?;
        wait_until("a new leader", || {
            c.leader(&c.all()).is_some_and(|l| l != leader)
        })
        .await?;
        tokio::time::sleep(3 * INTERVAL).await;
        done.send_replace(true);
        let reads = reader.await?;
        // server.md §9.2 (`ss.py`), ruling M4d-Q53: the loop does not restart at a leader
        // change, so a server healthy throughout keeps its time; one a tick flipped is dated
        // anew (ruling M4d-Q55).
        let mut kept = 0;
        for h in c.all() {
            let seen: Vec<(bool, GoTime)> = reads.iter().map(|r| r[&id(h)]).collect();
            if seen.iter().all(|(healthy, _)| *healthy) {
                assert!(seen.iter().all(|s| s.1 == seen[0].1), "s{h}: {seen:?}");
                kept += 1;
            }
        }
        assert!(kept >= 1, "{reads:?}");
        Ok(())
    });
    sim.run().unwrap();
}

/// `http-api.md` §7.4: a fresh configuration's values.
fn defaults() -> AutopilotConfig {
    AutopilotConfig {
        cleanup_dead_servers: true,
        last_contact_threshold: SECOND / 5,
        max_trailing_logs: 250,
        min_quorum: 0,
        server_stabilization_time: 10 * SECOND,
        ..AutopilotConfig::default()
    }
}

async fn autopilot(i: usize) -> Result<AutopilotConfig> {
    let body = rpc(&addr(i), "Operator.AutopilotGetConfiguration", &dc(false)).await?;
    Ok(de(&body))
}

// req: RFT-005
#[test]
fn bootstrap_writes_the_default_autopilot_config() {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three(""));
    sim.client("test", async move {
        c.started().await?;
        wait_until("an establishment", || {
            c.all()
                .iter()
                .any(|i| c.node(*i).is_some_and(|n| n.establishments() >= 1))
        })
        .await?;
        let start = Instant::now();
        let leader = c.wait_leader(&c.all()).await?;
        let stored = loop {
            let stored = autopilot(leader).await?;
            if stored.create_index > 0 {
                break stored;
            }
            assert!(start.elapsed() <= Duration::from_secs(2), "{stored:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        // ruling M4d-Q54: written once, with the index it got.
        assert!(start.elapsed() <= Duration::from_secs(2));
        assert_eq!(stored.create_index, stored.modify_index);
        let want = AutopilotConfig {
            create_index: stored.create_index,
            modify_index: stored.modify_index,
            ..defaults()
        };
        assert_eq!(stored, want);
        transfer_leader(leader).await?;
        let new = loop {
            if let Some(l) = c.leader(&c.all()).filter(|l| *l != leader)
                && c.node(l).is_some_and(|n| n.establishments() >= 1)
            {
                break l;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        tokio::time::sleep(INTERVAL).await;
        assert_eq!(autopilot(new).await?, stored);
        Ok(())
    });
    sim.run().unwrap();
}

/// A quiet 3-server cluster at `raft_multiplier` `n` stays healthy for 30 s: openraft's own
/// heartbeat is `n` × 100 ms, and the leader's contact ticker keeps each follower's last contact
/// at most 100 ms, under the 200 ms threshold (ruling M4d-Q69).
fn quiet_cluster_stays_healthy(n: u32) {
    let mut sim = sim(240);
    let opts = NodeOpts {
        performance: format!("raft_multiplier = {n}"),
        ..three("")
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let (first, _) = health_until(leader, false, 4 * INTERVAL, all_healthy(3)).await?;
        let since = stable(&first);
        let end = Instant::now() + Duration::from_secs(30);
        let (mut reads, mut worst) = (0, Duration::ZERO);
        while Instant::now() < end {
            let (reply, _) = health(leader, false).await?;
            assert_eq!(
                (reply.healthy, reply.failure_tolerance),
                (true, 1),
                "{reply:?}"
            );
            assert_eq!(stable(&reply), since);
            // The health tick samples every 2 s, at a fixed phase in the simulation; the
            // followers' own `LastContact` (rpc.md §9.19), read every 25 ms, shows the whole
            // sawtooth.
            for f in &followers {
                let stats: RaftStats = de(&rpc(&addr(*f), "Status.RaftStats", &[0x80]).await?);
                worst = worst.max(parse_go(&stats.last_contact).unwrap());
            }
            reads += 1;
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(reads >= 500, "{reads}");
        // ruling M4d-Q69: the contact tick (100 ms) plus the link, under the 200 ms threshold.
        assert!(worst <= Duration::from_millis(110), "{worst:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, RFT-006
#[test]
fn quiet_cluster_stays_healthy_at_the_default_multiplier() {
    // config.md §9.7: 5 is the default.
    quiet_cluster_stays_healthy(5);
}

// req: RFT-005, RFT-006
#[test]
fn quiet_cluster_stays_healthy_at_multiplier_10() {
    // config.md §9.7: 10 is the largest; openraft's heartbeat is 1 s there.
    quiet_cluster_stays_healthy(10);
}
