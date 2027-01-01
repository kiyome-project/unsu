//! `Operator.RaftGetConfiguration`, `RaftRemovePeerByID`, `RaftRemovePeerByAddress`,
//! `AutopilotGetConfiguration`, `AutopilotSetConfiguration`, `FeatureGateGet`, `FeatureGateSet` and
//! `Usage` on three servers (`rpc.md` §5.1, §9.12, §9.13, §9.16 n, §9.17 p, q; `http-api.md` §7.3,
//! §7.4; `agent-operations.md` §11; rulings M4c-Q27, Q40, Q97 to Q99, M13-Q16, Q17). `ServerHealth` and `AutopilotState` are in `tests/autopilot.rs`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::time::Duration;

use kiyome_rpc::{CallError, EMPTY_MAP};
use serde::de::DeserializeOwned;
use support::{
    Cluster, NodeOpts, Opts, Raw, Result, TICK, addr, enc, heal, host, isolate, node_id, raw, rpc,
    sim, wait_until,
};
use tokio::time::Instant;
use unsu_rpc::GATES_NEED_ALL;
use unsu_server::LOG_TAG;
use unsu_state::FeatureGates;
use unsu_structs::{
    AutopilotConfig, AutopilotSetConfigRequest, DCSpecificRequest, DirEntry, FeatureGate,
    FeatureGateGetRequest, FeatureGateGetResponse, FeatureGateSetRequest, FeatureGateSetResponse,
    NodeService, RaftConfigurationResponse, RaftRemovePeerRequest, RegisterRequest, ServiceConnect,
    ServiceUsage, SystemMetadataEntry, SystemMetadataRequest, TxnKVOp, TxnOp, TxnRequest,
    UsageRequest, UsageResponse,
};

/// rpc.md §9.4: the follower's one prefix.
const PREFIX: &str = "rpc error making call: ";
/// "At once", through a follower that forwards.
const AT_ONCE: Duration = Duration::from_millis(50);
const SECOND: i64 = 1_000_000_000;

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
                    // Without gossip a server knows no name but its own.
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
fn remove_leader_through_a_follower_answers_a_success() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // ruling: M4c-Q120 (amended): the follower sees the leader go before its reply comes, and
        // then that the removal has committed.
        let reply = rpc(
            &addr(followers[0]),
            "Operator.RaftRemovePeerByID",
            &remove(&id(leader), ""),
        )
        .await?;
        assert_eq!(reply, EMPTY_MAP);
        // Known when it answers, not only later.
        assert!(!peers(followers[0]).await.contains(&addr(leader)));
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
fn a_removal_right_after_another_change_answers_a_success() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let (gone, asked) = (followers[0], followers[1]);
        let method = "Operator.RaftRemovePeerByAddress";
        // Opens the session, so that the second call is there at once.
        configuration(asked, false).await;
        rpc(&addr(leader), method, &remove("", &addr(gone))).await?;
        // The follower does not know yet that this one has committed.
        let m = c.server(asked).unwrap().metrics().borrow().clone();
        assert!(*m.membership_config.log_id() > m.last_applied);
        let reply = rpc(&addr(asked), method, &remove("", &addr(leader))).await?;
        assert_eq!(reply, EMPTY_MAP);
        assert_eq!(peers(asked).await, [addr(asked)]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn a_removal_that_dies_with_the_leader_answers_leader_changed() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // Opens the session to the leader, which stays open; nothing reaches the leader any more.
        configuration(followers[0], false).await;
        support::isolate(leader, &followers);
        let start = Instant::now();
        let fresh = "6f1c9a52-4f39-4c2e-9d0a-3b8e1f5d7c21";
        let (own, other) = (remove(&id(leader), ""), remove("", &addr(leader)));
        let never = remove(fresh, "");
        // ruling: M4c-Q120 (amended): still a member, by ID and by address; and one that never
        // was a member has not been removed.
        let answers = tokio::join!(
            refused(followers[0], "Operator.RaftRemovePeerByID", &own),
            refused(followers[0], "Operator.RaftRemovePeerByAddress", &other),
            refused(followers[0], "Operator.RaftRemovePeerByID", &never),
        );
        let changed = format!("{PREFIX}the leader changed during the call");
        assert_eq!(answers, (changed.clone(), changed.clone(), changed));
        // Answered once the new leader is known, not at the end of the hold (7 s).
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
        let new = c.wait_leader(&followers).await?;
        // Not sent again to the new leader.
        c.converged(&followers).await?;
        assert_eq!(c.server(new).unwrap().peers().len(), 3);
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
fn concurrent_removals_run_one_after_the_other() {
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
        assert_eq!((a.await??, b.await??), (EMPTY_MAP.into(), EMPTY_MAP.into()));
        assert_eq!(peers(leader).await, [addr(leader)]);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005
#[test]
fn operator_removal_waits_for_the_change_that_holds_the_lock() {
    // ruling: M4d-Q61 (amended)
    const WAIT: Duration = Duration::from_secs(5);
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let s = c.server(leader).unwrap();
        let held = s.membership_lock().lock().await;
        for i in [leader, followers[1]] {
            let start = Instant::now();
            let body = remove(&id(followers[0]), "");
            let e = refused(i, "Operator.RaftRemovePeerByID", &body).await;
            let e = e.strip_prefix(PREFIX).unwrap_or(&e);
            assert_eq!(e, "a Raft configuration change is in progress; try again");
            let took = start.elapsed();
            assert!(took >= WAIT && took <= WAIT + AT_ONCE, "{took:?}");
        }
        // One that is not in the configuration waits for nothing.
        let start = Instant::now();
        let body = remove("nope", "");
        refused(leader, "Operator.RaftRemovePeerByID", &body).await;
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());

        let start = Instant::now();
        let waits = tokio::spawn(async move {
            let body = remove(&id(followers[0]), "");
            rpc(&addr(followers[1]), "Operator.RaftRemovePeerByID", &body).await
        });
        tokio::time::sleep(WAIT * 4 / 5).await;
        assert!(!waits.is_finished());
        drop(held);
        assert_eq!(waits.await??, EMPTY_MAP);
        assert!(start.elapsed() < WAIT, "{:?}", start.elapsed());
        assert_eq!(peers(leader).await.len(), 2);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-004, RFT-005
#[test]
fn what_raft_has_at_the_end_of_its_hold_may_have_been_done() {
    // ruling: M16-Q17
    let mut sim = sim(120);
    let opts = Opts {
        // With the default the leader still leads at the end of the hold (M8-Q27).
        performance: "raft_multiplier = 5".into(),
        ..named()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        up(&c).await?;
        let txn = TxnRequest {
            ops: Some(vec![TxnOp {
                kv: Some(Box::new(TxnKVOp {
                    verb: "set".into(),
                    dir_ent: DirEntry {
                        key: "k".into(),
                        ..DirEntry::default()
                    },
                })),
                ..TxnOp::default()
            }]),
            ..TxnRequest::default()
        };
        for method in ["Txn.Apply", "Operator.RaftRemovePeerByID"] {
            let leader = c.wait_leader(&c.all()).await?;
            let followers: Vec<usize> = c.all().into_iter().filter(|i| *i != leader).collect();
            let body = if method == "Txn.Apply" {
                enc(&txn)
            } else {
                remove(&id(followers[0]), "")
            };
            isolate(leader, &followers);
            let e = refused(leader, method, &body).await;
            assert_eq!(
                e, "no commit within the propose timeout; the write may have been done",
                "{method}"
            );
            heal(leader, &followers);
            tokio::time::sleep(Duration::from_secs(20)).await;
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005
#[test]
fn a_removal_looks_again_after_its_wait() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let (first, second) = (followers[0], followers[1]);
        let s = c.server(leader).unwrap();
        let ask = |i: usize, method: &'static str| {
            let body = remove(&id(i), &addr(i));
            tokio::spawn(async move { rpc(&addr(leader), method, &body).await })
        };
        let by = ["Operator.RaftRemovePeerByID", "Operator.RaftRemovePeerByAddress"];
        let held = s.membership_lock().lock().await;
        // Another removal was faster.
        let all = by.map(|method| ask(first, method));
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(held);
        for answer in all {
            assert_eq!(answer.await??, EMPTY_MAP);
        }
        assert_eq!(peers(leader).await.len(), 2);

        // The address belongs to another server by then, which nobody asked to remove. The lock is
        // served in order.
        let held = s.membership_lock().lock().await;
        let gone = tokio::spawn({
            let s = s.clone();
            async move { s.remove_server(node_id(second, 3)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let added = tokio::spawn({
            let s = s.clone();
            async move { s.add_nonvoter(7, addr(second)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let asked = ask(second, by[1]);
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(held);
        let answer = asked.await?;
        gone.await??;
        added.await??;
        assert!(
            matches!(&answer, Err(CallError::Remote(e)) if e == "a Raft configuration change is in progress; try again"),
            "{answer:?}"
        );
        let m = s.metrics().borrow().clone();
        assert!(m.membership_config.membership().get_node(&7).is_some());
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005
#[test]
fn a_removal_whose_caller_goes_away_ends_its_wait() {
    // ruling: M4d-Q61 (amended)
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let s = c.server(leader).unwrap();
        for i in [leader, followers[1]] {
            let held = s.membership_lock().lock().await;
            let mut raw = Raw::open(&addr(i)).await?;
            let body = remove(&id(followers[0]), "");
            raw.send("Operator.RaftRemovePeerByID", &body).await?;
            tokio::time::sleep(Duration::from_secs(1)).await;
            raw.reset();
            tokio::time::sleep(Duration::from_secs(1)).await;
            drop(held);
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert_eq!(peers(leader).await.len(), 3, "asked at s{i}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005
#[test]
fn a_removal_whose_leader_is_deposed_in_its_wait_goes_to_the_next_one() {
    // ruling: M4d-Q61 (amended)
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (old, followers) = up(&c).await?;
        let s = c.server(old).unwrap();
        let held = s.membership_lock().lock().await;
        let waits = tokio::spawn(async move {
            let body = remove(&id(old), "");
            rpc(&addr(old), "Operator.RaftRemovePeerByID", &body).await
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        for f in &followers {
            turmoil::partition(host(old), host(*f));
        }
        let new = c.wait_leader(&followers).await?;
        for f in &followers {
            turmoil::repair(host(old), host(*f));
        }
        wait_until("the next leader", || s.leader_addr() == Some(addr(new))).await?;
        assert!(!waits.is_finished());
        drop(held);
        assert_eq!(waits.await??, EMPTY_MAP);
        assert_eq!(peers(new).await.len(), 2);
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

const DNS: &str = "localized-dns";

fn set_gate(name: &str, enabled: bool, cas: u64) -> Vec<u8> {
    enc(&FeatureGateSetRequest {
        name: name.into(),
        enabled,
        expected_policy_index: cas,
        ..FeatureGateSetRequest::default()
    })
}

/// Sets `localized-dns` through host `i`.
async fn set(i: usize, enabled: bool, cas: u64) -> FeatureGateSetResponse {
    let body = set_gate(DNS, enabled, cas);
    de(&rpc(&addr(i), "Operator.FeatureGateSet", &body)
        .await
        .unwrap())
}

/// The gates of host `i`'s leader, by the order of `rpc.md` §9.13, and the index.
async fn shown(i: usize) -> (Vec<FeatureGate>, u64) {
    let reply = rpc(&addr(i), "Operator.FeatureGateGet", &feature_get(0, 0)).await;
    let reply: FeatureGateGetResponse = de(&reply.unwrap());
    assert!(!reply.uninitialized);
    (reply.features.unwrap(), reply.index)
}

/// Runs `test` on one server, where a set needs no gossip.
fn alone<T: Future<Output = Result> + 'static>(test: impl FnOnce(Cluster) -> T + 'static) {
    let mut sim = sim(60);
    let opts = Opts {
        // For `purge`.
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    let driver = c.clone();
    sim.client("test", async move {
        up(&c).await?;
        test(c).await
    });
    driver.run(&mut sim);
}

// req: WIRE-001, FSM-1
#[test]
fn a_gate_is_set_and_unset() {
    alone(async |_| {
        let (before, index) = shown(1).await;
        let got = set(1, true, 0).await;
        // agent-operations.md §11.2
        let now = got.feature.policy_index;
        assert!(got.applied && now > index);
        let want = FeatureGate {
            desired_enabled: true,
            effective_enabled: true,
            source: "operator".into(),
            reason: "operator-enabled".into(),
            policy_index: now,
            status_index: now,
            ..before[1].clone()
        };
        assert_eq!(got.feature, want);
        // One index for all.
        let other = FeatureGate {
            policy_index: now,
            status_index: now,
            ..before[0].clone()
        };
        assert_eq!(shown(1).await, (vec![other.clone(), want], now));

        let got = set(1, false, now).await;
        assert!(got.applied && got.feature.policy_index > now);
        assert!(!got.feature.desired_enabled && !got.feature.effective_enabled);
        assert_eq!(got.feature.reason, "operator-disabled");
        assert_eq!(got.feature.source, "operator");
        assert_eq!(shown(1).await.0[0].source, "registry-default");
        // A gate alone.
        let body = enc(&FeatureGateGetRequest {
            name: DNS.into(),
            ..FeatureGateGetRequest::default()
        });
        let one: FeatureGateGetResponse =
            de(&rpc(&addr(1), "Operator.FeatureGateGet", &body).await?);
        assert_eq!(one.features, Some(vec![got.feature]));
        Ok(())
    });
}

// req: WIRE-001
#[test]
fn cas_0_always_sets() {
    alone(async |_| {
        let first = set(1, true, 0).await.feature.policy_index;
        let second = set(1, false, 0).await;
        assert!(second.applied && second.feature.policy_index > first);
        // A stale index is no error: the gate as it stands.
        for stale in [1, first] {
            let got = set(1, true, stale).await;
            assert!(!got.applied);
            assert_eq!(got.feature, second.feature);
        }
        Ok(())
    });
}

// req: WIRE-001
#[test]
fn the_same_value_writes_nothing() {
    alone(async |c| {
        // The default is not yet what an operator has set.
        let first = set(1, false, 0).await;
        assert_eq!(first.feature.source, "operator");
        let last = last_log(&c, 1);
        for cas in [0, first.feature.policy_index] {
            assert_eq!(set(1, false, cas).await, first);
        }
        // Not with an old index.
        assert!(!set(1, false, 1).await.applied);
        assert_eq!(last_log(&c, 1), last);
        Ok(())
    });
}

// req: FSM-1
#[test]
fn defaults_write_nothing() {
    alone(async |c| {
        shown(1).await;
        let (gates, index) = c.server(1).unwrap().reader().snapshot().feature_gates();
        assert_eq!((gates, index), (FeatureGates::default(), 0));
        // What is shown without one is its index for `cas`.
        assert!(!set(1, true, 2).await.applied);
        assert!(set(1, true, 1).await.applied);
        Ok(())
    });
}

// req: WIRE-001
#[test]
fn two_sets_with_one_cas() {
    alone(async |_| {
        let at = set(1, true, 0).await.feature.policy_index;
        let (a, b) = tokio::join!(set(1, false, at), set(1, false, at));
        // Where the second comes late it finds its value set, but another index.
        assert!(a.applied != b.applied, "{a:?} {b:?}");
        Ok(())
    });
}

// req: WIRE-004, FSM-3
#[test]
fn a_blocking_gate_read_wakes() {
    alone(async |_| {
        let (_, index) = shown(1).await;
        let start = Instant::now();
        let waits = tokio::spawn(async move {
            let body = feature_get(index, 30 * SECOND);
            rpc(&addr(1), "Operator.FeatureGateGet", &body).await
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waits.is_finished());
        let now = set(1, true, 0).await.feature.policy_index;
        let reply: FeatureGateGetResponse = de(&waits.await??);
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(reply.index, now);
        assert!(reply.features.unwrap()[1].effective_enabled);
        Ok(())
    });
}

// req: FSM-3
#[test]
fn a_gate_survives_snapshot_and_restart() {
    alone(async |c| {
        let feature = set(1, true, 0).await.feature;
        c.purge(&[1]).await?;
        c.crash(1);
        wait_until("crash", || c.running().is_empty()).await?;
        c.restart(1);
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let (gates, index) = shown(1).await;
        assert_eq!(gates[1], feature);
        assert_eq!(index, feature.policy_index);
        Ok(())
    });
}

fn nodes() -> NodeOpts {
    NodeOpts {
        n: 3,
        ..NodeOpts::default()
    }
}

// req: FSM-1, FSM-2
#[test]
fn a_gate_is_not_set_beside_an_older_server() {
    let logs = support::capture::Logs::default();
    let guard = tracing::subscriber::set_default(logs.clone());
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes());
    let driver = c.clone();
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        // Until the health loop has seen them all.
        let body = set_gate(DNS, true, 0);
        let mut done = Err(CallError::Timeout);
        for _ in 0..100 {
            done = rpc(&addr(followers[1]), "Operator.FeatureGateSet", &body).await;
            if done.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let at = de::<FeatureGateSetResponse>(&done?).feature.policy_index;

        let pool = c.node(followers[0]).unwrap();
        let mine = pool.membership().lan().local_member().tags;
        for older in [None, Some("0")] {
            let mut tags = mine.clone();
            tags.remove(LOG_TAG);
            tags.extend(older.map(|v| (LOG_TAG.to_owned(), v.to_owned())));
            pool.membership().lan().set_tags(tags).await?;
            tokio::time::sleep(Duration::from_secs(5)).await;
            let body = set_gate(DNS, false, 0);
            for (i, prefix) in [(leader, ""), (followers[1], PREFIX)] {
                let text = refused(i, "Operator.FeatureGateSet", &body).await;
                assert_eq!(text, format!("{prefix}{GATES_NEED_ALL}"));
            }
            // What writes nothing is answered.
            assert!(set(leader, true, 0).await.applied);
            assert!(!set(leader, false, 1).await.applied);
            assert_eq!(shown(leader).await.1, at);
        }
        // Once, by the leader alone: the tags were changed twice without one between that is right.
        assert_eq!(logs.count(tracing::Level::ERROR, "older unsu"), 1);
        // Another build that applies the same log is none.
        let mut tags = mine.clone();
        tags.insert("build".into(), "2.1.1:12345678".into());
        tags.insert("unsu".into(), "0.1.1".into());
        pool.membership().lan().set_tags(tags).await?;
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(set(leader, false, at).await.applied);
        // All have the same, by the same entry.
        let all = c.converged(&c.all()).await?;
        assert!(!all.feature_gates().0.policy.settings.unwrap()[DNS].enabled);

        // Its sockets go on its own host.
        drop(pool);
        // One that is gone has said nothing since, but its version is known.
        c.crash(followers[0]);
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert!(set(leader, true, 0).await.applied);
        Ok(())
    });
    driver.run(&mut sim);
    drop(guard);
}

// req: WIRE-001
#[test]
fn an_unknown_gate_is_named() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        for (i, prefix) in [(leader, ""), (followers[0], PREFIX)] {
            let want = format!("{prefix}unknown feature gate \"nope\"");
            let body = set_gate("nope", true, 0);
            assert_eq!(refused(i, "Operator.FeatureGateSet", &body).await, want);
            let body = enc(&FeatureGateGetRequest {
                name: "nope".into(),
                // It does not wait.
                min_query_index: 1,
                ..FeatureGateGetRequest::default()
            });
            assert_eq!(refused(i, "Operator.FeatureGateGet", &body).await, want);
        }
        // Without gossip nobody knows the version of the others.
        let body = set_gate(DNS, true, 0);
        let text = refused(leader, "Operator.FeatureGateSet", &body).await;
        assert_eq!(text, GATES_NEED_ALL);
        Ok(())
    });
    sim.run().unwrap();
}

/// What host `i` answers, and its count of `dc1`.
async fn usage(i: usize, request: UsageRequest) -> (UsageResponse, ServiceUsage) {
    let reply = rpc(&addr(i), "Operator.Usage", &enc(&request)).await;
    let reply: UsageResponse = de(&reply.unwrap());
    let all = reply.usage.clone().unwrap();
    assert_eq!(all.len(), 1);
    let usage = all.into_values().next().unwrap();
    (reply, usage)
}

fn instance(node: &str, service: &str, kind: &str, native: bool) -> Vec<u8> {
    raw(
        0,
        &enc(&RegisterRequest {
            node: node.into(),
            address: "192.0.2.9".into(),
            service: Some(Box::new(NodeService {
                id: format!("{service}-1"),
                service: service.into(),
                kind: kind.into(),
                connect: ServiceConnect {
                    native,
                    ..ServiceConnect::default()
                },
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        }),
    )
}

// req: WIRE-001
#[test]
fn a_follower_answers_usage_itself() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &named());
    let driver = c.clone();
    sim.client("test", async move {
        let (leader, followers) = up(&c).await?;
        let all = c.all();
        // An empty one: index 1, as every read of what was never written.
        let (reply, counted) = usage(leader, UsageRequest::default()).await;
        assert_eq!((reply.index, counted.nodes, counted.services), (1, 0, 0));
        assert_eq!(counted.connect_service_instances.unwrap().len(), 7);
        // The counts of agent-operations.md §11.1, as of `e4wire-1.txt`.
        for (node, service, kind, native) in [
            ("s1", "consul", "", false),
            ("s2", "consul", "", false),
            ("s3", "consul", "", false),
            ("c1", "web", "", false),
            ("c1", "db", "typical", true),
            ("c2", "web", "", false),
        ] {
            c.propose(&all, instance(node, service, kind, native))
                .await?;
        }
        let last = c.converged(&all).await?.index();
        let own = |usage: &ServiceUsage, kind: &str| {
            usage.connect_service_instances.as_ref().unwrap()[kind]
        };
        for i in [leader, followers[0]] {
            let (reply, counted) = usage(i, UsageRequest::default()).await;
            assert_eq!(reply.index, last);
            assert!(reply.known_leader);
            assert_eq!(counted.services, 3);
            assert_eq!(counted.service_instances, 6);
            assert_eq!(counted.billable_service_instances, 3);
            assert_eq!(counted.nodes, 5);
            assert_eq!(own(&counted, "connect-native"), 1);
            assert_eq!(own(&counted, "connect-proxy"), 0);
        }
        // Another datacenter, and all of them: its own.
        let other = UsageRequest {
            datacenter: "nope".into(),
            global: true,
            ..UsageRequest::default()
        };
        assert_eq!(usage(leader, other).await.1.nodes, 5);

        // A proxy is none that is billed.
        let other = followers[1];
        let waits = tokio::spawn(async move {
            let request = UsageRequest {
                min_query_index: last,
                max_query_time: 30 * SECOND,
                ..UsageRequest::default()
            };
            usage(other, request).await
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waits.is_finished());
        let entry = instance("c1", "web-proxy", "connect-proxy", false);
        c.propose(&all, entry).await?;
        let (reply, counted) = waits.await?;
        assert!(reply.index > last);
        assert_eq!(counted.billable_service_instances, 3);
        assert_eq!(counted.service_instances, 7);
        assert_eq!(own(&counted, "connect-proxy"), 1);

        // Without a leader, what it has.
        c.crash(leader);
        c.crash(followers[1]);
        tokio::time::sleep(Duration::from_secs(5)).await;
        let (_, counted) = usage(followers[0], UsageRequest::default()).await;
        assert_eq!(counted.nodes, 5);
        let consistent = enc(&UsageRequest {
            require_consistent: true,
            ..UsageRequest::default()
        });
        let text = refused(followers[0], "Operator.Usage", &consistent).await;
        assert_eq!(text, "No cluster leader");
        Ok(())
    });
    driver.run(&mut sim);
}

// req: WIRE-001
#[test]
fn consistent_usage_at_a_follower() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &named());
    sim.client("test", async move {
        let (_, followers) = up(&c).await?;
        // ruling: M13-Q17: its leader answers, where Consul's follower refuses.
        let request = UsageRequest {
            require_consistent: true,
            ..UsageRequest::default()
        };
        let (reply, _) = usage(followers[0], request).await;
        assert_eq!((reply.last_contact, reply.known_leader), (0, true));
        Ok(())
    });
    sim.run().unwrap();
}
