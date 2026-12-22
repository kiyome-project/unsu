//! `Operator.RaftGetConfiguration`, `RaftRemovePeerByID`, `RaftRemovePeerByAddress`,
//! `AutopilotGetConfiguration`, `AutopilotSetConfiguration` and `FeatureGateGet` on three
//! servers, and `ServerHealth` and `AutopilotState` (`rpc.md` §5.1, §9.12, §9.13, §9.16 m, n,
//! §9.17 p, q, w; `http-api.md` §7.3, §7.4; `server.md` §9.2, §9.3; rulings M4c-Q27, Q40, Q97
//! to Q99, Q108, Q137).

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
use kiyome_rpc::{CallError, EMPTY_MAP};
use serde::de::DeserializeOwned;
use support::{Cluster, Opts, Result, TICK, addr, enc, kv_set, node_id, raw, rpc, sim, wait_until};
use tokio::time::Instant;
use unsu_state::KvRead as _;
use unsu_structs::go::GoTime;
use unsu_structs::{
    AutopilotConfig, AutopilotHealthReply, AutopilotServerHealth, AutopilotSetConfigRequest,
    AutopilotStateReply, DCSpecificRequest, FeatureGate, FeatureGateGetRequest,
    FeatureGateGetResponse, RaftConfigurationResponse, RaftRemovePeerRequest, SystemMetadataEntry,
    SystemMetadataRequest,
};

/// rpc.md §9.4: the follower's one prefix.
const PREFIX: &str = "rpc error making call: ";
/// "At once", through a follower that forwards.
const AT_ONCE: Duration = Duration::from_millis(50);
const SECOND: i64 = 1_000_000_000;
/// openraft's heartbeat at `raft_multiplier` 1 (ruling M4c-Q13).
const HEARTBEAT: Duration = Duration::from_millis(100);

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

/// Three servers named `s1` to `s3` (`node_name`).
fn named() -> Opts {
    Opts {
        host_hcl: (1..=3).map(|i| format!("node_name = \"s{i}\"")).collect(),
        ..Opts::default()
    }
}

/// Host `i`'s server ID, the UUID string of its node ID (ruling M4c-Q97).
fn id(i: usize) -> String {
    uuid::Uuid::from_u128(node_id(i, 3)).to_string()
}

fn dc(stale: bool) -> Vec<u8> {
    enc(&DCSpecificRequest {
        allow_stale: stale,
        ..DCSpecificRequest::default()
    })
}

/// The `Error` of a refused call.
async fn refused(i: usize, method: &str, body: &[u8]) -> String {
    match rpc(&addr(i), method, body).await {
        Err(CallError::Remote(e)) => e,
        other => panic!("{method} on s{i}: {other:?}"),
    }
}

async fn configuration(i: usize, stale: bool) -> RaftConfigurationResponse {
    de(&rpc(&addr(i), "Operator.RaftGetConfiguration", &dc(stale))
        .await
        .unwrap())
}

async fn peers(i: usize) -> Vec<String> {
    de(&rpc(&addr(i), "Status.Peers", &EMPTY_MAP).await.unwrap())
}

fn last_log(c: &Cluster, i: usize) -> u64 {
    let s = c.server(i).unwrap();
    let last = s.metrics().borrow().last_log_index;
    last.unwrap()
}

/// Starts three servers, waits for a leader and for every server to hold the same state, and
/// returns the leader and the followers.
async fn up(c: &Cluster) -> Result<(usize, Vec<usize>)> {
    c.started().await?;
    let leader = c.wait_leader(&c.all()).await?;
    c.converged(&c.all()).await?;
    let followers = c.all().into_iter().filter(|i| *i != leader).collect();
    Ok((leader, followers))
}

// req: WIRE-004
#[test]
fn raft_configuration_follows_section_9_16_n() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        for i in c.all() {
            for stale in [false, true] {
                let reply = configuration(i, stale).await;
                // A default call is the leader's reply (rpc.md §9.4); a stale one is i's own.
                let answering = if stale { i } else { leader };
                // rpc.md §9.16 n: `Index` 0.
                assert_eq!(reply.index, 0);
                let servers = reply.servers.unwrap();
                assert_eq!(servers.len(), 3);
                for s in &servers {
                    assert!(uuid::Uuid::parse_str(&s.id).is_ok(), "{}", s.id);
                    let host = c.all().into_iter().find(|h| id(*h) == s.id).unwrap();
                    // rpc.md §9.16 n: the answering server's own index in every entry.
                    assert_eq!(s.last_index, last_log(&c, answering));
                    // http-api.md §7.3: the string "3".
                    assert_eq!(s.protocol_version, "3");
                    assert!(s.voter);
                    assert_eq!(s.leader, host == leader, "{s:?}");
                    assert_eq!(s.address, addr(host));
                    // ruling M4c-Q97: the answering server's own name only.
                    let name = if host == answering {
                        format!("s{host}")
                    } else {
                        String::new()
                    };
                    assert_eq!(s.node, name, "s{i} stale {stale}");
                }
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn stale_raft_configuration_lists_the_membership_order() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        up(&c).await?;
        // rulings M4c-Q27, Q97: the order of `Status.Peers`, on every server.
        for i in c.all() {
            let addrs: Vec<String> = configuration(i, true)
                .await
                .servers
                .unwrap()
                .into_iter()
                .map(|s| s.address)
                .collect();
            assert_eq!(addrs, peers(i).await);
            assert_eq!(addrs, peers(1).await);
        }
        Ok(())
    });
    sim.run().unwrap();
}

fn remove(id: &str, address: &str) -> Vec<u8> {
    enc(&RaftRemovePeerRequest {
        id: id.into(),
        address: address.into(),
        ..RaftRemovePeerRequest::default()
    })
}

// req: WIRE-004
#[test]
fn remove_peer_refusals_match_http_api() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let fresh = "6f1c9a52-4f39-4c2e-9d0a-3b8e1f5d7c21";
        // http-api.md §7.3, rpc.md §9.17 p: the exact texts.
        let cases = [
            (
                "Operator.RaftRemovePeerByID",
                remove(fresh, ""),
                format!("id \"{fresh}\" was not found in the Raft configuration"),
            ),
            (
                "Operator.RaftRemovePeerByID",
                remove("", ""),
                "id \"\" was not found in the Raft configuration".to_owned(),
            ),
            (
                "Operator.RaftRemovePeerByAddress",
                remove("", "10.89.235.99:8300"),
                "address \"10.89.235.99:8300\" was not found in the Raft configuration".to_owned(),
            ),
            (
                "Operator.RaftRemovePeerByAddress",
                remove("", ""),
                "address \"\" was not found in the Raft configuration".to_owned(),
            ),
        ];
        let before = last_log(&c, leader);
        for (method, body, text) in &cases {
            assert_eq!(&refused(leader, method, body).await, text);
            assert_eq!(
                refused(followers[0], method, body).await,
                format!("{PREFIX}{text}")
            );
        }
        // rpc.md §9.17 p: none moves `last_log_index`.
        assert_eq!(last_log(&c, leader), before);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn remove_peer_drops_the_voter() {
    // http-api.md §7.3: a follower by address leaves two voters.
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let (gone, kept) = (followers[0], followers[1]);
        let reply = rpc(
            &addr(leader),
            "Operator.RaftRemovePeerByAddress",
            &remove("", &addr(gone)),
        )
        .await?;
        assert_eq!(reply, EMPTY_MAP);
        for i in [leader, kept] {
            wait_until("two peers", || c.server(i).unwrap().peers().len() == 2).await?;
            let p = peers(i).await;
            assert_eq!(p.len(), 2);
            assert!(!p.contains(&addr(gone)), "{p:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn remove_peer_drops_the_leader() {
    // ruling M4c-Q98: the leader by ID; a new leader among the other two. A test of its own:
    // the test pool outlives one simulation only (support's `rpc`).
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let reply = rpc(
            &addr(leader),
            "Operator.RaftRemovePeerByID",
            &remove(&id(leader), ""),
        )
        .await?;
        assert_eq!(reply, EMPTY_MAP);
        let new = c.wait_leader(&followers).await?;
        assert_ne!(new, leader);
        for i in &followers {
            wait_until("two peers", || c.server(*i).unwrap().peers().len() == 2).await?;
            let p = peers(*i).await;
            assert_eq!(p.len(), 2);
            assert!(!p.contains(&addr(leader)), "{p:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn remove_leader_through_a_follower_answers_leader_changed() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // ruling: M4c-Q120: the follower sees the leader go before its reply comes, so it
        // answers the M4c-Q83 text, and the removal has committed all the same.
        let e = refused(
            followers[0],
            "Operator.RaftRemovePeerByID",
            &remove(&id(leader), ""),
        )
        .await;
        assert_eq!(e, format!("{PREFIX}the leader changed during the call"));
        c.wait_leader(&followers).await?;
        for i in &followers {
            wait_until("two peers", || c.server(*i).unwrap().peers().len() == 2).await?;
            assert!(!peers(*i).await.contains(&addr(leader)));
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn remove_last_voter_is_refused() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let own = c.server(1).unwrap().metrics().borrow().id;
        let own = uuid::Uuid::from_u128(own).to_string();
        // ruling: M4c-Q98; unsu text: openraft refuses an empty membership.
        assert_eq!(
            refused(1, "Operator.RaftRemovePeerByID", &remove(&own, "")).await,
            "cannot remove the last voter of the Raft configuration"
        );
        assert_eq!(peers(1).await, [addr(1)]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn concurrent_removal_is_refused_while_one_is_in_progress() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let call = |gone: usize| {
            tokio::spawn(async move {
                let body = remove("", &addr(gone));
                rpc(&addr(leader), "Operator.RaftRemovePeerByAddress", &body).await
            })
        };
        let (a, b) = (call(followers[0]), call(followers[1]));
        let mut answers = [a.await?, b.await?];
        answers.sort_by_key(std::result::Result::is_err);
        // unsu text: openraft refuses a second change before the first commits.
        assert_eq!(answers[0].as_deref().unwrap(), EMPTY_MAP);
        match &answers[1] {
            Err(CallError::Remote(e)) => {
                assert_eq!(e, "a Raft configuration change is in progress; try again");
            }
            other => panic!("{other:?}"),
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// http-api.md §7.4, rpc.md §9.17 q: a fresh configuration's values.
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

async fn autopilot(i: usize) -> AutopilotConfig {
    de(
        &rpc(&addr(i), "Operator.AutopilotGetConfiguration", &dc(false))
            .await
            .unwrap(),
    )
}

async fn set_autopilot(i: usize, cas: bool, config: AutopilotConfig) -> bool {
    let body = enc(&AutopilotSetConfigRequest {
        cas,
        config,
        ..AutopilotSetConfigRequest::default()
    });
    de(&rpc(&addr(i), "Operator.AutopilotSetConfiguration", &body)
        .await
        .unwrap())
}

// req: WIRE-004
#[test]
fn autopilot_get_answers_the_defaults_before_any_write() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // ruling M4c-Q99: the defaults, `CreateIndex` and `ModifyIndex` 0; rpc.md §5.1: the
        // config map itself, no query meta.
        for i in [leader, followers[0]] {
            for stale in [false, true] {
                let reply = rpc(&addr(i), "Operator.AutopilotGetConfiguration", &dc(stale)).await?;
                assert_eq!(reply, enc(&defaults()));
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn autopilot_set_without_cas_replies_false() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // rpc.md §5.1: `false` without CAS, and the config is stored.
        let first = AutopilotConfig {
            max_trailing_logs: 251,
            ..defaults()
        };
        assert!(!set_autopilot(followers[0], false, first.clone()).await);
        let stored = autopilot(leader).await;
        assert_eq!(stored.max_trailing_logs, 251);
        assert!(stored.modify_index > 0);
        assert_eq!(stored.create_index, stored.modify_index);
        // rpc.md §9.17 q: CAS with the current `ModifyIndex` gives true ...
        let second = AutopilotConfig {
            max_trailing_logs: 252,
            ..stored.clone()
        };
        assert!(set_autopilot(leader, true, second).await);
        let now = autopilot(leader).await;
        assert_eq!(now.max_trailing_logs, 252);
        assert_eq!(now.create_index, stored.create_index);
        assert!(now.modify_index > stored.modify_index);
        // ... and an old one false, changing nothing (rpc.md §9.12).
        let third = AutopilotConfig {
            max_trailing_logs: 253,
            ..stored
        };
        assert!(!set_autopilot(leader, true, third).await);
        assert_eq!(autopilot(leader).await, now);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn operator_reads_ignore_min_query_index() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // rpc.md §9.17 q: 2^40 and 3 s answer at once, without and with `AllowStale`.
        let body = |allow_stale| {
            enc(&DCSpecificRequest {
                min_query_index: 1 << 40,
                max_query_time: 3 * SECOND,
                allow_stale,
                ..DCSpecificRequest::default()
            })
        };
        for (i, stale) in [leader, followers[0]]
            .into_iter()
            .flat_map(|i| [(i, false), (i, true)])
        {
            let body = body(stale);
            for method in [
                "Operator.RaftGetConfiguration",
                "Operator.AutopilotGetConfiguration",
            ] {
                let start = Instant::now();
                rpc(&addr(i), method, &body).await?;
                assert!(
                    start.elapsed() <= AT_ONCE,
                    "{method} on s{i}, stale {stale}: {:?}",
                    start.elapsed()
                );
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// rpc.md §9.13: the two gates, with `PolicyIndex` and `StatusIndex` `index`.
fn gates(index: u64) -> Vec<FeatureGate> {
    let gate = |name: &str, description: &str| FeatureGate {
        name: name.into(),
        description: description.into(),
        stage: "experimental".into(),
        min_version: "2.1.0".into(),
        owner: "proxycfg".into(),
        default_enabled: false,
        desired_enabled: false,
        effective_enabled: false,
        eligible: true,
        before_minimum_version: "disabled".into(),
        reason: "default-disabled".into(),
        source: "registry-default".into(),
        policy_index: index,
        status_index: index,
    };
    vec![
        gate(
            "api-gateway-upstream-routing",
            "Compose API Gateway HTTPRoutes with upstream routing policy",
        ),
        gate(
            "localized-dns",
            "Add inline virtual DNS and egress recursor DNS listeners to connect-proxy sidecars",
        ),
    ]
}

/// rpc.md §9.13: the leader's reply at `index`.
fn feature_reply(index: u64) -> Vec<u8> {
    enc(&FeatureGateGetResponse {
        features: Some(gates(index)),
        index,
        known_leader: true,
        ..FeatureGateGetResponse::default()
    })
}

fn feature_get(min: u64, wait: i64) -> Vec<u8> {
    enc(&FeatureGateGetRequest {
        min_query_index: min,
        max_query_time: wait,
        ..FeatureGateGetRequest::default()
    })
}

/// A system-metadata upsert of `feature-gates-state` (`snapshot.md` §5, type 31).
fn gates_state(value: &str) -> Vec<u8> {
    let body = enc(&SystemMetadataRequest {
        op: "upsert".into(),
        entry: Some(Box::new(SystemMetadataEntry {
            key: "feature-gates-state".into(),
            value: value.into(),
            ..SystemMetadataEntry::default()
        })),
        ..SystemMetadataRequest::default()
    });
    raw(31, &body)
}

/// The `ModifyIndex` of `feature-gates-state` on host `i`.
fn gates_index(c: &Cluster, i: usize) -> u64 {
    let snap = c.server(i).unwrap().reader().snapshot();
    snap.system_metadata("feature-gates-state")
        .unwrap()
        .modify_index
}

// req: WIRE-004
#[test]
fn feature_gate_get_matches_section_9_13() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        // ruling M4c-Q40: 1 on a fresh state.
        let reply = rpc(&addr(leader), "Operator.FeatureGateGet", &feature_get(0, 0)).await?;
        assert_eq!(reply, feature_reply(1));
        c.propose(&c.all(), gates_state("{}")).await?;
        let index = gates_index(&c, leader);
        assert!(index > 1);
        let reply = rpc(&addr(leader), "Operator.FeatureGateGet", &feature_get(0, 0)).await?;
        assert_eq!(reply, feature_reply(index));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn feature_gate_get_blocks_on_its_index() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        rpc(&addr(leader), "Status.Leader", &EMPTY_MAP).await?;
        // rpc.md §9.17 q: blocks the whole wait (2 s plus up to 1/16, rpc.md §9.5).
        let start = Instant::now();
        let reply = rpc(
            &addr(leader),
            "Operator.FeatureGateGet",
            &feature_get(1, 2 * SECOND),
        )
        .await?;
        let took = start.elapsed();
        assert!(
            took >= Duration::from_secs(2) && took <= Duration::from_millis(2125) + 10 * TICK,
            "{took:?}"
        );
        assert_eq!(reply, feature_reply(1));
        // A write of the system-metadata entry at 1 s wakes it at 1 s.
        let start = Instant::now();
        let blocked = tokio::spawn(async move {
            let body = feature_get(1, 2 * SECOND);
            let reply = rpc(&addr(leader), "Operator.FeatureGateGet", &body).await;
            (reply, start.elapsed())
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        c.propose(&c.all(), gates_state("{}")).await?;
        let written = start.elapsed();
        let (reply, took) = blocked.await?;
        assert!(
            took >= Duration::from_secs(1) && took <= written + 10 * TICK,
            "{took:?}"
        );
        assert_eq!(reply?, feature_reply(gates_index(&c, leader)));
        Ok(())
    });
    sim.run().unwrap();
}

/// `Operator.ServerHealth` on host `i`: the reply as decoded, and as a generic value for its
/// keys and formats.
async fn health(i: usize, stale: bool) -> (AutopilotHealthReply, Value) {
    let body = rpc(&addr(i), "Operator.ServerHealth", &dc(stale))
        .await
        .unwrap();
    (de(&body), de(&body))
}

/// The keys of a map value, in wire order.
fn keys(v: &Value) -> Vec<&str> {
    match v {
        Value::Map(pairs) => pairs.iter().map(|(k, _)| k.as_str().unwrap()).collect(),
        other => panic!("not a map: {other:?}"),
    }
}

/// The entry of host `h` in a health reply.
fn entry_of(reply: &AutopilotHealthReply, h: usize) -> &AutopilotServerHealth {
    let servers = reply.servers.as_ref().unwrap();
    servers.iter().find(|s| s.id == id(h)).unwrap()
}

/// The `StableSince` of each entry, by ID.
fn stable(reply: &AutopilotHealthReply) -> BTreeMap<String, GoTime> {
    let servers = reply.servers.as_ref().unwrap();
    servers
        .iter()
        .map(|s| (s.id.clone(), s.stable_since))
        .collect()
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

/// Advances every running host's clock by `d` while `d` passes.
async fn pass(c: &Cluster, d: Duration) {
    tokio::time::sleep(d).await;
    for i in c.all() {
        c.clock(i).advance(d);
    }
}

/// With `MaxTrailingLogs` 0, crashes follower `f` and writes one key; returns once `live`, the
/// other follower, has it.
async fn trail(c: &Cluster, leader: usize, f: usize, live: usize) -> Result {
    let zero = AutopilotConfig {
        max_trailing_logs: 0,
        ..defaults()
    };
    assert!(!set_autopilot(leader, false, zero).await);
    c.crash(f);
    wait_until("the crash", || c.server(f).is_none()).await?;
    c.propose(&[leader], kv_set("trail", b"x".to_vec())).await?;
    wait_until("the live follower to apply the write", || {
        c.server(live)
            .is_some_and(|s| s.reader().snapshot().kv_get("trail").0.is_some())
    })
    .await
}

// req: WIRE-004, RFT-005
#[test]
fn server_health_matches_section_9_17_w() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        let (reply, raw) = health(leader, false).await;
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
            assert!(uuid::Uuid::parse_str(&s.id).is_ok(), "{}", s.id);
            // rpc.md §9.17 w: SerfStatus 1 for alive; ruling M4c-Q137: OQ-03's version.
            assert_eq!((s.serf_status, s.version.as_str()), (1, "2.1.1"));
            assert!(s.voter && s.healthy, "{s:?}");
            assert_eq!(s.address, addr(h));
            assert_eq!(s.leader, h == leader);
            // ruling M4c-Q97: the answering server's own name only.
            let name = if h == leader {
                format!("s{h}")
            } else {
                String::new()
            };
            assert_eq!(s.name, name);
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
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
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
                (id(h).as_str(), addr(h).as_str())
            );
            assert_eq!(info.is_leader, h == leader);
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
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    let cc = c.clone();
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // server.md §9.2: a server trailing by more than `MaxTrailingLogs` is unhealthy;
        // §9.3: 2 healthy voters of 3 leave no tolerance.
        trail(&c, leader, followers[0], followers[1]).await?;
        let (reply, _) = health(leader, false).await;
        assert!(!entry_of(&reply, followers[0]).healthy);
        assert!(entry_of(&reply, followers[1]).healthy);
        assert_eq!((reply.healthy, reply.failure_tolerance), (false, 0));
        Ok(())
    });
    cc.run(&mut sim);

    let mut sim = support::sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        // server.md §9.3: 1 healthy voter of 1, quorum 1. A pool of its own: `rpc`'s outlives
        // the first simulation.
        let reply: AutopilotHealthReply = support::call(&addr(1), "Operator.ServerHealth").await;
        assert_eq!((reply.healthy, reply.failure_tolerance), (true, 0));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, RFT-005
#[test]
fn stale_server_health_on_a_follower_is_its_own() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let f = followers[0];
        let flags = |r: &AutopilotHealthReply| {
            let leads: Vec<bool> = c.all().iter().map(|h| entry_of(r, *h).leader).collect();
            (r.failure_tolerance, leads)
        };
        // rpc.md §9.17 w: a default call on a follower is the leader's reply.
        let (on_leader, _) = health(leader, false).await;
        let (forwarded, _) = health(f, false).await;
        assert_eq!(flags(&forwarded), flags(&on_leader));
        assert_eq!(entry_of(&forwarded, leader).name, format!("s{leader}"));
        // ruling M4c-Q108: a stale call is answered by the follower, from its own view.
        turmoil::hold(support::host(leader), support::host(f));
        tokio::time::sleep(3 * HEARTBEAT).await;
        let (stale, _) = health(f, true).await;
        turmoil::release(support::host(leader), support::host(f));
        assert_eq!(entry_of(&stale, f).name, format!("s{f}"));
        assert_eq!(entry_of(&stale, leader).name, "");
        assert!(entry_of(&stale, leader).leader);
        // ruling M4c-Q62: the time since this follower last heard from the leader.
        let contact = entry_of(&stale, leader).last_contact;
        assert!(
            contact >= 3 * i64::try_from(HEARTBEAT.as_nanos())?,
            "{contact}"
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, ARC-7
#[test]
fn stable_since_moves_only_when_health_flips() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    let cc = c.clone();
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // ruling M4c-Q137: set when first seen, kept while the health holds.
        let first = stable(&health(leader, false).await.0);
        pass(&c, Duration::from_secs(5)).await;
        let second = stable(&health(leader, false).await.0);
        assert_eq!(first, second);
        pass(&c, Duration::from_secs(5)).await;
        trail(&c, leader, followers[0], followers[1]).await?;
        let third = stable(&health(leader, false).await.0);
        assert!(
            third[&id(followers[0])].sec > second[&id(followers[0])].sec,
            "{third:?}"
        );
        for h in [leader, followers[1]] {
            assert_eq!(third[&id(h)], second[&id(h)]);
        }
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-005, ARC-7
#[test]
fn new_leader_starts_stable_since_afresh() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    let cc = c.clone();
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // ruling M4c-Q108: each follower keeps times of its own view first.
        let mut before = BTreeMap::new();
        for f in &followers {
            before.insert(*f, stable(&health(*f, true).await.0));
        }
        pass(&c, Duration::from_secs(5)).await;
        c.crash(leader);
        let new = c.wait_leader(&followers).await?;
        // ruling M4c-Q137: a new leader starts from an empty state (server.md §9.2), so even
        // its own entry, healthy throughout, is stable from now.
        let after = stable(&health(new, false).await.0);
        for h in &followers {
            let (was, now) = (before[&new][&id(*h)], after[&id(*h)]);
            assert_eq!(now.sec, was.sec + 5, "s{h}");
        }
        Ok(())
    });
    cc.run(&mut sim);
}
