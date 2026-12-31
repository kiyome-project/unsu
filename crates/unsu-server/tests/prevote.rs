//! A voter that comes back does not depose a leader that has its quorum (RFT-004; ruling M8-Q27).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::time::Duration;

use kiyome_raft::openraft::ServerState;
use support::{
    Cluster, ELECTION_MAX, NodeOpts, Opts, Result, addr, enc, heal, isolate, kv_set, node_uuid,
    rpc, sim, wait_until,
};
use unsu_structs::KeyRequest;

const S: Duration = Duration::from_secs(1);

/// What happens to a follower before it is back.
#[derive(Clone, Copy, Debug)]
enum Away {
    Frozen,
    CutOff,
    Removed,
}

#[allow(clippy::many_single_char_names, reason = "as in the other files here")]
fn it_deposes_nobody(n: usize, away: Away) -> Result {
    let cleanup = matches!(away, Away::Removed);
    let opts = NodeOpts {
        n,
        hcl: format!("autopilot {{\n  cleanup_dead_servers = {cleanup}\n}}"),
        ..NodeOpts::default()
    };
    let mut sim = sim(240);
    let c = Cluster::start_nodes(&mut sim, &opts);
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        wait_until("the leader establishes", || {
            c.node(l).unwrap().establishments() == 1
        })
        .await?;
        // Past the first health rounds.
        tokio::time::sleep(20 * S).await;
        let f = others[0];
        let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != f).collect();
        let term = |i| c.server(i).unwrap().metrics().borrow().current_term;
        let before = term(l);
        match away {
            Away::Frozen => {
                // It wakes between two heartbeats: one that it gets first renews the leader's lease.
                isolate(f, &rest);
                tokio::time::sleep(S / 40).await;
                heal(f, &rest);
                c.wake_after(f, 30 * S);
            }
            Away::CutOff => {
                isolate(f, &rest);
                tokio::time::sleep(30 * S).await;
                heal(f, &rest);
            }
            Away::Removed => {
                isolate(f, &rest);
                wait_until("autopilot removes it", || {
                    let m = c.server(l).unwrap().metrics();
                    let m = m.borrow();
                    let mut members = m.membership_config.membership().nodes();
                    members.all(|(id, _)| *id != node_uuid(f).as_u128())
                })
                .await?;
                tokio::time::sleep(10 * S).await;
                heal(f, &rest);
            }
        }
        let back = tokio::time::Instant::now();
        while back.elapsed() < 30 * S {
            let (now, at) = (term(l), back.elapsed());
            let own = term(f);
            assert_eq!(
                now, before,
                "{n} {away:?}: deposed {at:?} after it was back, {own}"
            );
            tokio::time::sleep(S / 100).await;
        }
        assert_eq!(c.node(l).unwrap().establishments(), 1);
        Ok(())
    });
    sim.run()
}

/// A leader that no quorum answers holds its place for 3 leases. To its clients it is as any server
/// without a leader before and after; back again, it follows the one that was elected meanwhile.
// req: RFT-004
#[test]
fn a_leader_cut_off_steps_down_and_accepts_the_next() -> Result {
    let mut sim = sim(240);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 3,
            ..NodeOpts::default()
        },
    );
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        let old = c.server(l).unwrap();
        tokio::time::sleep(ELECTION_MAX).await;
        isolate(l, &rest);
        let cut = tokio::time::Instant::now();
        let leads = || old.metrics().borrow().state == ServerState::Leader;
        wait_until("it steps down", || !leads()).await?;
        let held = cut.elapsed();
        assert!(
            held > 2 * ELECTION_MAX && held < 4 * ELECTION_MAX,
            "{held:?}"
        );
        assert_eq!(old.leader_addr(), None);
        let new = c.wait_leader(&rest).await?;
        let term = c.server(new).unwrap().metrics().borrow().current_term;
        heal(l, &rest);
        tokio::time::sleep(30 * S).await;
        for i in c.all() {
            let metrics = c.server(i).unwrap().metrics();
            assert_eq!(metrics.borrow().current_term, term);
        }
        assert_eq!(c.leader(&c.all()), Some(new));
        Ok(())
    });
    sim.run()
}

/// A server that cannot be elected keeps the vote of its leader. Its clients see that there is none,
/// and one that waits is served as soon as the same leader is back.
// req: RFT-004, WIRE-004
#[test]
fn a_follower_cut_off_knows_no_leader_until_it_is_back() -> Result {
    let mut sim = sim(240);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        let (f, s) = (rest[0], c.server(rest[0]).unwrap());
        c.propose(&c.all(), kv_set("a", b"v".to_vec())).await?;
        let vote = s.metrics().borrow().vote;
        for _ in 0..2 {
            isolate(f, &[l, rest[1]]);
            wait_until("no leader", || s.leader_addr().is_none()).await?;
            tokio::time::sleep(10 * S).await;
            assert_eq!(s.leader_addr(), None);
            let get = enc(&KeyRequest {
                key: "a".into(),
                ..KeyRequest::default()
            });
            let read = tokio::spawn(async move { rpc(&addr(f), "KVS.Get", &get).await });
            tokio::time::sleep(2 * S).await;
            assert!(!read.is_finished());
            heal(f, &[l, rest[1]]);
            let back = tokio::time::Instant::now();
            read.await??;
            assert!(back.elapsed() < 2 * S, "{:?}", back.elapsed());
            assert_eq!(s.leader_addr(), Some(addr(l)));
            assert_eq!(s.metrics().borrow().vote, vote);
        }
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn a_frozen_follower_deposes_nobody_among_3() -> Result {
    it_deposes_nobody(3, Away::Frozen)
}

// req: RFT-004
#[test]
fn a_follower_cut_off_deposes_nobody_among_3() -> Result {
    it_deposes_nobody(3, Away::CutOff)
}

// req: RFT-004
#[test]
fn a_removed_voter_deposes_nobody_among_3() -> Result {
    it_deposes_nobody(3, Away::Removed)
}

// req: RFT-004
#[test]
fn a_frozen_follower_deposes_nobody_among_5() -> Result {
    it_deposes_nobody(5, Away::Frozen)
}

// req: RFT-004
#[test]
fn a_follower_cut_off_deposes_nobody_among_5() -> Result {
    it_deposes_nobody(5, Away::CutOff)
}

// req: RFT-004
#[test]
fn a_removed_voter_deposes_nobody_among_5() -> Result {
    it_deposes_nobody(5, Away::Removed)
}
