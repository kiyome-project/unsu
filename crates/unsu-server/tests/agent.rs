//! How a server goes (Task 22a): killed, stopped, or leaving, and what its cluster and its own
//! caller see of it (`server.md` §9.7, `config.md` §9.9; rulings M4d-Q106, Q107).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_gossip::MemberStatus;
use support::{
    Cluster, NodeOpts, Result, addr, enc, heal, host, isolate, kv_set, node_uuid, rpc, sim,
    transfer_leader, wait_until, within,
};
use tokio::time::Instant;
use unsu_state::KvRead as _;
use unsu_structs::{DirEntry, KVSRequest};

const S: Duration = Duration::from_secs(1);
/// ruling M4c-Q139: 3 × `election_timeout_max`, 2 s at `raft_multiplier` 1.
const BOUND: Duration = Duration::from_secs(6);
/// config.md §9.9: the drain time by default.
const DRAIN: Duration = Duration::from_secs(5);

type Steps = Arc<Mutex<Vec<String>>>;

fn nodes(n: usize) -> NodeOpts {
    NodeOpts {
        n,
        ..NodeOpts::default()
    }
}

/// Waits until every pool lists every server alive and the catalog has them; the leader and the
/// others.
async fn up(c: &Cluster) -> Result<(usize, Vec<usize>)> {
    c.started().await?;
    let l = c.wait_leader(&c.all()).await?;
    wait_until("every pool and the catalog to list every server", || {
        let all = c.all();
        all.iter().all(|i| {
            let snap = c.server(*i).unwrap().reader().snapshot();
            support::alive(c, *i) == all.len() && all.iter().all(|j| snap.node(&host(*j)).is_some())
        })
    })
    .await?;
    assert_eq!(c.leader(&c.all()), Some(l));
    Ok((l, c.all().into_iter().filter(|i| *i != l).collect()))
}

/// Shuts host `i` down in the background; its steps so far, and the end.
fn stop(c: &Cluster, i: usize, leave: bool) -> (Steps, tokio::task::JoinHandle<Duration>) {
    let steps = c.node(i).unwrap().shutdown_log();
    let (c, start) = (c.clone(), Instant::now());
    let ended = tokio::spawn(async move {
        c.shutdown_node(i, leave).await.unwrap();
        start.elapsed()
    });
    (steps, ended)
}

fn has(steps: &Steps, step: &str) -> bool {
    steps.lock().unwrap().iter().any(|s| s == step)
}

/// The status of host `i` in the LAN pool of host `at`.
fn status(c: &Cluster, at: usize, i: usize) -> Option<MemberStatus> {
    let members = c.node(at)?.membership().lan().members();
    members.iter().find(|m| m.name == host(i)).map(|m| m.status)
}

/// Whether host `i` is in neither the Raft membership nor the catalog of each of `among`.
fn gone(c: &Cluster, among: &[usize], i: usize) -> bool {
    among.iter().all(|a| {
        let s = c.server(*a).unwrap();
        let member = {
            let m = s.metrics();
            let m = m.borrow();
            let id = node_uuid(i).as_u128();
            m.membership_config.membership().get_node(&id).is_some()
        };
        !member && s.reader().snapshot().node(&host(i)).is_none()
    })
}

/// Sets `<prefix>0`..`<prefix>19` on host `i` over RPC, all at once; the keys it acknowledged.
fn burst(i: usize, prefix: &'static str) -> tokio::task::JoinHandle<Vec<String>> {
    tokio::spawn(async move {
        let sets: Vec<_> = (0..20)
            .map(|n| {
                let key = format!("{prefix}{n}");
                tokio::spawn(async move {
                    let body = enc(&KVSRequest {
                        op: "set".into(),
                        dir_ent: DirEntry {
                            key: key.clone(),
                            ..DirEntry::default()
                        },
                        ..KVSRequest::default()
                    });
                    rpc(&addr(i), "KVS.Apply", &body).await.ok().map(|_| key)
                })
            })
            .collect();
        let mut acknowledged = Vec::new();
        for set in sets {
            acknowledged.extend(set.await.unwrap());
        }
        acknowledged
    })
}

/// A leadership transfer that ends without another leader, as its client goes away; the next is
/// then refused.
async fn failed_transfer(c: &Cluster, l: usize) -> Result {
    let s = c.server(l).unwrap();
    let transfer = tokio::spawn(async move { transfer_leader(l).await.unwrap() });
    wait_until("the transfer", || s.heartbeats_paused()).await?;
    transfer.abort();
    wait_until("its end", || !s.heartbeats_paused()).await?;
    // ruling: M4d-Q87: at once.
    let at = Instant::now();
    assert!(transfer_leader(l).await.is_err() && at.elapsed() < S);
    Ok(())
}

// req: RFT-004, RFT-005
#[test]
fn three_server_cluster_survives_leader_kill() {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(3));
    let cc = c.clone();
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        c.propose(&c.all(), kv_set("before", b"v".to_vec())).await?;
        c.crash(l);
        wait_until("the crash", || c.server(l).is_none()).await?;
        within(BOUND, "a new leader", || c.leader(&others).is_some()).await?;
        c.propose(&others, kv_set("after", b"v".to_vec())).await?;
        c.restart_node(l);
        wait_until("the killed server to start", || c.starts(l) == 2).await?;
        let snap = c.converged(&c.all()).await?;
        assert!(snap.kv_get("before").0.is_some() && snap.kv_get("after").0.is_some());
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004, RFT-005
#[test]
fn shutdown_leaves_the_pool() -> Result {
    for leave in [true, false] {
        let mut sim = sim(120);
        // Four, so that dead-server cleanup removes one at once, as in config.md §9.9.
        let c = Cluster::start_nodes(&mut sim, &nodes(4));
        sim.client("test", async move {
            let (l, followers) = up(&c).await?;
            let f = followers[0];
            let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != f).collect();
            let (steps, ended) = stop(&c, f, leave);
            let mut seen = Vec::new();
            wait_until("the end, and the rest to drop the server", || {
                let now = status(&c, l, f);
                if seen.last() != Some(&now) {
                    seen.push(now);
                }
                ended.is_finished() && gone(&c, &rest, f)
            })
            .await?;
            let lefts = |i: &usize| status(&c, *i, f) == Some(MemberStatus::Left);
            wait_until("every other server to list it left", || {
                rest.iter().all(lefts)
            })
            .await?;
            // config.md §9.9: only without a leave it shows as failed.
            let failed = seen.contains(&Some(MemberStatus::Failed));
            assert_eq!(failed, !leave, "{seen:?}");
            for step in ["hand-over", "leave"] {
                assert_eq!(has(&steps, step), leave, "{step}: {steps:?}");
            }
            assert_eq!(c.leader(&rest), Some(l));
            c.propose(&rest, kv_set("after", b"v".to_vec())).await?;
            Ok(())
        });
        sim.run()?;
    }
    Ok(())
}

// req: RFT-004, RFT-005
#[test]
fn leaving_leader_hands_over_during_the_cooldown() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(3));
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        failed_transfer(&c, l).await?;
        let first = burst(l, "first");
        let (steps, ended) = stop(&c, l, true);
        wait_until("the hand-over", || !steps.lock().unwrap().is_empty()).await?;
        assert!(
            has(&steps, "hand-over") && !has(&steps, "leave"),
            "{steps:?}"
        );
        let new = c.leader(&others).ok_or("no other server leads")?;
        // It still serves: these go through it to the new leader.
        let second = burst(l, "second");
        ended.await?;
        assert_eq!(steps.lock().unwrap()[1], "leader: drained");
        let mut acknowledged = first.await?;
        assert_eq!(acknowledged.len(), 20);
        acknowledged.extend(second.await?);
        assert!(acknowledged.len() > 20);
        wait_until("the rest to drop the server", || gone(&c, &others, l)).await?;
        assert_eq!(c.leader(&others), Some(new));
        let snap = c.converged(&others).await?;
        for key in acknowledged {
            assert!(snap.kv_get(&key).0.is_some(), "{key} is lost");
        }
        Ok(())
    });
    sim.run()
}

// req: RFT-004, RFT-005
#[test]
fn a_leave_waits_for_a_running_transfer() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(3));
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        let s = c.server(l).unwrap();
        let running = tokio::spawn(async move { transfer_leader(l).await.unwrap() });
        wait_until("the transfer", || s.heartbeats_paused()).await?;
        drop(s);
        let (steps, ended) = stop(&c, l, true);
        tokio::time::sleep(S / 2).await;
        assert!(steps.lock().unwrap().is_empty(), "{steps:?}");
        // Its client goes away, so it ends without another leader and starts the cooldown.
        running.abort();
        wait_until("the hand-over", || !steps.lock().unwrap().is_empty()).await?;
        assert!(
            has(&steps, "hand-over") && !has(&steps, "leave"),
            "{steps:?}"
        );
        assert!(c.leader(&others).is_some());
        ended.await?;
        Ok(())
    });
    sim.run()
}

// req: RFT-004, RFT-005
#[test]
fn a_leaving_leader_of_two_does_not_strand_the_other() -> Result {
    // The follower's vote is needed for its removal as well.
    for leader in [true, false] {
        let mut sim = sim(120);
        let c = Cluster::start_nodes(&mut sim, &nodes(2));
        sim.client("test", async move {
            let (l, followers) = up(&c).await?;
            c.propose(&c.all(), kv_set("before", b"v".to_vec())).await?;
            let (leaving, stays) = if leader {
                (l, followers[0])
            } else {
                (followers[0], l)
            };
            let s = c.server(stays).unwrap();
            // The removal comes only after the gossip leave has ended (ruling M4d-Q107).
            let change = s.membership_lock().lock().await;
            let (steps, ended) = stop(&c, leaving, true);
            wait_until("the gossip leave", || has(&steps, "leave")).await?;
            tokio::time::sleep(S).await;
            drop(change);
            ended.await?;
            assert!(gone(&c, &[stays], leaving), "s{leaving}");
            assert_eq!(c.leader(&[stays]), Some(stays));
            // At once: nothing waits for the server that left.
            s.propose(kv_set("after", b"v".to_vec())).await?;
            assert!(s.reader().snapshot().kv_get("before").0.is_some());
            Ok(())
        });
        sim.run()?;
    }
    Ok(())
}

// req: RFT-004, RFT-005
#[test]
fn a_server_that_nobody_can_remove_does_not_wait() -> Result {
    // The only voter of a cluster, and a server that is in none.
    for (hcl, last) in [("", "still a member"), ("bootstrap_expect = 3", "removed")] {
        let mut sim = sim(60);
        let opts = NodeOpts {
            host_hcl: vec![hcl.to_owned()],
            ..nodes(1)
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        sim.client("test", async move {
            c.started().await?;
            tokio::time::sleep(5 * S).await;
            let (steps, ended) = stop(&c, 1, true);
            let took = ended.await?;
            assert!(has(&steps, "hand-over") && has(&steps, last), "{steps:?}");
            assert!(took < DRAIN, "{took:?}");
            Ok(())
        });
        sim.run()?;
    }
    Ok(())
}

// req: RFT-004, RFT-005
#[test]
fn a_leader_that_cannot_hand_over_leaves_after_the_bound() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(3));
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        c.propose(&c.all(), kv_set("before", b"v".to_vec())).await?;
        isolate(l, &others);
        let (steps, ended) = stop(&c, l, true);
        let took = ended.await?;
        assert_eq!(
            steps.lock().unwrap()[0],
            "hand-over: leadership transfer did not complete within 6s"
        );
        assert!(has(&steps, "leave") && has(&steps, "still a member"));
        // The bound, both waits of the gossip leave with its pause, and the two of a drain time.
        assert!(
            took >= BOUND && took <= BOUND + 11 * S + 2 * DRAIN,
            "{took:?}"
        );
        heal(l, &others);
        c.wait_leader(&others).await?;
        c.propose(&others, kv_set("after", b"v".to_vec())).await?;
        let snap = c.converged(&others).await?;
        assert!(snap.kv_get("before").0.is_some());
        Ok(())
    });
    sim.run()
}

// req: RFT-004, FSM-2
#[test]
fn a_halt_reaches_fatal() -> Result {
    // While it runs, and during a leave, which it does not hold up.
    for leaving in [false, true] {
        let mut sim = sim(120);
        let c = Cluster::start_nodes(&mut sim, &nodes(3));
        sim.client("test", async move {
            let (l, followers) = up(&c).await?;
            let f = followers[0];
            let s = c.server(l).unwrap();
            let mut fatal = c.node(f).unwrap().fatal();
            assert!(fatal.borrow().is_none());
            let ended = if leaving {
                let (steps, ended) = stop(&c, f, true);
                wait_until("the leave to begin", || has(&steps, "join: drained")).await?;
                Some(ended)
            } else {
                None
            };
            // Type 127 without the ignore flag is unknown: FSM-2 halts, on every server.
            assert!(s.propose(vec![0x7f, 0x80]).await.is_err());
            within(S, "the halt", || fatal.has_changed().unwrap_or(true)).await?;
            let reason = fatal.borrow_and_update().clone().unwrap();
            assert!(reason.contains("127"), "{reason}");
            if let Some(ended) = ended {
                ended.await?;
                assert_eq!(fatal.borrow().as_deref(), Some(&*reason));
            }
            Ok(())
        });
        sim.run()?;
    }
    Ok(())
}
