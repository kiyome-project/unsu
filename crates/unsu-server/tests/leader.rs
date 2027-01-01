//! The leadership-scoped loop of `ServerNode`: the leader's subsystems start when it
//! establishes leadership and stop when it loses it, halts or shuts down; a restore restarts
//! them (spec 03 §3, `server.md` §4; rulings M4d-Q16 to Q18, Q28, Q31).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::time::Duration;

use kiyome_gossip::MemberStatus;
use support::{
    Cluster, NodeOpts, Result, addr, archive_with, capture, enc, heal, host, isolate, rpc, sim,
    wait_until, within,
};
use tokio::sync::broadcast::error::RecvError;
use tracing::Level;
use unsu_server::GossipEvent;
use unsu_structs::{CoordinateCoordinate, CoordinateUpdateRequest, Session, SessionRequest};

/// A static three-node cluster.
fn three() -> NodeOpts {
    NodeOpts {
        n: 3,
        ..NodeOpts::default()
    }
}

/// Waits for an established leader whose `reconciler` runs, and returns it.
async fn established(c: &Cluster, among: &[usize]) -> Result<usize> {
    let l = c.wait_leader(among).await?;
    wait_until("the reconciler runs", || {
        c.node(l)
            .is_some_and(|n| n.leader_tasks().contains(&"reconciler"))
    })
    .await?;
    Ok(l)
}

// req: RFT-004, ARC-3
#[test]
fn subsystems_start_when_leadership_is_established() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        assert_eq!(c.node(l).unwrap().establishments(), 1);
        for f in c.all().into_iter().filter(|f| *f != l) {
            let n = c.node(f).unwrap();
            assert!(n.leader_tasks().is_empty(), "s{f}: {:?}", n.leader_tasks());
            assert_eq!(n.establishments(), 0);
        }
        Ok(())
    });
    sim.run()
}

// req: RFT-004, ARC-3
#[test]
fn subsystems_stop_when_leadership_is_lost() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let old = established(&c, &c.all()).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|f| *f != old).collect();
        isolate(old, &others);
        let new = established(&c, &others).await?;
        heal(old, &others);
        within(
            Duration::from_secs(5),
            "the old leader's subsystems stop",
            || c.node(old).unwrap().leader_tasks().is_empty(),
        )
        .await?;
        assert_eq!(c.node(new).unwrap().establishments(), 1);
        Ok(())
    });
    sim.run()
}

// req: RFT-004, ARC-3
#[test]
fn halted_leader_stops_its_subsystems() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        let n = c.node(l).unwrap();
        // Type 127 without the ignore flag is unknown: FSM-2 halts.
        assert!(n.server().propose(vec![0x7f, 0x80]).await.is_err());
        assert!(n.server().halted().is_some());
        within(Duration::from_secs(1), "the halted leader stops", || {
            n.server().leadership().borrow().is_none() && n.leader_tasks().is_empty()
        })
        .await
    });
    sim.run()
}

// req: RFT-004, ARC-3
#[test]
fn restore_restarts_the_subsystems() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        let n = c.node(l).unwrap();
        assert_eq!(n.establishments(), 1);
        let restores = *n.server().restores().borrow();
        n.server()
            .restore(archive_with(1, &[("k".into(), b"v".to_vec())]))
            .await?;
        assert!(*n.server().restores().borrow() > restores);
        within(
            Duration::from_secs(5),
            "the leader establishes again",
            || n.establishments() == 2 && n.leader_tasks().contains(&"reconciler"),
        )
        .await
    });
    sim.run()
}

// req: RFT-004, ARC-3
#[test]
fn shutdown_stops_the_leader_loop_first() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        wait_until("every pool lists three alive members", || {
            c.all().iter().all(|i| {
                c.node(*i).is_some_and(|n| {
                    let m = n.membership().lan().members();
                    m.iter().filter(|m| m.status == MemberStatus::Alive).count() == 3
                })
            })
        })
        .await?;
        let f = c.all().into_iter().find(|f| *f != l).unwrap();
        let log = c.node(f).unwrap().shutdown_log();
        c.shutdown_node(f, true).await?;
        assert_eq!(
            *log.lock().unwrap(),
            [
                "hand-over",
                "leader: drained",
                "bootstrap: drained",
                "join: drained",
                "leave",
                // The entry that removes it does not reach it (ruling M4d-Q107).
                "still a member",
                "server",
                "pools",
                "root: drained"
            ]
        );
        within(Duration::from_secs(5), "the others list it left", || {
            c.all().iter().filter(|i| **i != f).all(|i| {
                c.node(*i)
                    .unwrap()
                    .membership()
                    .lan()
                    .members()
                    .iter()
                    .any(|m| m.name == host(f) && m.status == MemberStatus::Left)
            })
        })
        .await?;

        let log = c.node(l).unwrap().shutdown_log();
        c.shutdown_node(l, false).await?;
        assert_eq!(
            *log.lock().unwrap(),
            [
                "leader: drained",
                "bootstrap: drained",
                "join: drained",
                "server",
                "pools",
                "root: drained"
            ]
        );
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn new_leader_sends_the_new_leader_event() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        // Subscribed before any election can end (election_timeout_min is 1 s).
        let mut events: Vec<_> = c
            .all()
            .into_iter()
            .map(|i| (i, c.node(i).unwrap().membership().subscribe()))
            .collect();
        let l = c.wait_leader(&c.all()).await?;
        let (_, rx) = events.iter_mut().find(|(i, _)| *i != l).unwrap();
        let payload = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match rx.recv().await {
                    // gossip.md §5, server.md §4 step 1
                    Ok(GossipEvent::User { name, payload, .. }) if name == "consul:new-leader" => {
                        return payload;
                    }
                    Ok(_) | Err(RecvError::Lagged(_)) => {}
                    Err(RecvError::Closed) => panic!("events closed"),
                }
            }
        })
        .await?;
        assert_eq!(payload, host(l).into_bytes());
        Ok(())
    });
    sim.run()
}

// req: RFT-004, ARC-3
#[test]
fn a_restarted_leader_and_an_added_node_start_without_subsystems() {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    c.add_node(&mut sim, &three());
    let h = c.clone();
    sim.client("test", async move {
        wait_until("s4 lists four alive members", || {
            h.node(4).is_some_and(|n| {
                let m = n.membership().lan().members();
                m.iter().filter(|m| m.status == MemberStatus::Alive).count() == 4
            })
        })
        .await?;
        let old = established(&h, &h.all()).await?;
        assert_eq!(h.starts(old), 1);
        h.restart_node(old);
        wait_until("the old leader is back", || h.starts(old) == 2).await?;
        let l = established(&h, &h.all()).await?;
        // A new process counts from 0; it may win again (ruling M4d-Q27).
        assert_eq!(h.node(old).unwrap().establishments(), u64::from(l == old));
        let s4 = h.node(4).unwrap();
        assert_eq!((s4.establishments(), s4.leader_tasks()), (0, vec![]));
        Ok(())
    });
    c.run(&mut sim);
}

// req: RFT-004
#[test]
fn a_leader_logs_that_its_majority_is_gone_and_back() {
    // ruling: M8-Q29. With the first it steps down before the line (ruling M8-Q27).
    for multiplier in [1, 5] {
        majority_gone_and_back(multiplier);
    }
}

fn majority_gone_and_back(multiplier: u32) {
    const GONE: &str = "no majority of the voters answers: this server no longer leads";
    const BACK: &str = "a majority of the voters answers again: this server leads";
    let logs = capture::Logs::default();
    let seen = logs.clone();
    let mut sim = sim(200);
    let opts = NodeOpts {
        performance: format!("raft_multiplier = {multiplier}"),
        ..three()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        let others: Vec<usize> = c.all().into_iter().filter(|f| *f != l).collect();
        c.crash(others[0]);
        // Before cleanup makes it a cluster of two.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let count = || {
            let gone = seen.count(Level::WARN, GONE);
            (gone, seen.count(Level::INFO, BACK))
        };
        assert_eq!(count(), (0, 0), "two of three are enough");
        c.crash(others[1]);
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert_eq!(count(), (1, 0));
        let lines = seen.lines();
        let line = lines.iter().find(|x| x.contains(GONE)).unwrap();
        assert!(line.contains(&host(others[1])), "{line}");
        c.restart(others[1]);
        // The line of another leader says enough.
        let back = || usize::from(c.leader(&[l, others[1]]) == Some(l));
        c.wait_leader(&[l, others[1]]).await?;
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert_eq!(count(), (1, back()));
        assert!(multiplier == 1 || back() == 1);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
}

// req: RFT-004, ARC-3
#[test]
fn isolated_leader_revokes_every_subsystem_at_once() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        let n = c.node(l).unwrap();
        let s = n.server().clone();
        // ruling M4d-Q48 (amended by M4d-Q69): server.md §4's order, once the transient
        // `new-leader-event` and `autopilot-config` ended.
        let all = [
            "contact-ticker",
            "tombstone-gc",
            "session-timers",
            "autopilot",
            "coordinates",
            "reconciler",
        ];
        wait_until("the default config is stored", || {
            s.reader().snapshot().autopilot_config().is_some()
                && s.reader().snapshot().node(&host(l)).is_some()
                && n.leader_tasks() == all
        })
        .await?;
        // A TTL session armed, a coordinate update waiting for its flush.
        let session = enc(&SessionRequest {
            op: "create".into(),
            session: Session {
                node: host(l),
                ttl: "30s".into(),
                ..Session::default()
            },
            ..SessionRequest::default()
        });
        rpc(&addr(l), "Session.Apply", &session).await?;
        assert_eq!(s.session_timers(), 1);
        // rpc.md §9.17 o: eight numbers.
        let coordinate = enc(&CoordinateUpdateRequest {
            node: host(l),
            coord: Some(Box::new(CoordinateCoordinate {
                vec: Some(vec![0.1; 8]),
                error: 1.5,
                adjustment: 0.0,
                height: 0.0001,
            })),
            ..CoordinateUpdateRequest::default()
        });
        rpc(&addr(l), "Coordinate.Update", &coordinate).await?;
        assert_eq!(s.pending_coordinates(), Some(1));
        let others: Vec<usize> = c.all().into_iter().filter(|f| *f != l).collect();
        isolate(l, &others);
        established(&c, &others).await?;
        // Before 6 s without a quorum the old leader is deposed once it hears the new
        // term (ruling M4d-Q16).
        heal(l, &others);
        wait_until("the old leader steps down", || {
            s.leadership().borrow().is_none()
        })
        .await?;
        within(Duration::from_millis(100), "every subsystem ends", || {
            n.leader_tasks().is_empty()
        })
        .await?;
        let log = n.shutdown_log();
        drop(n);
        c.shutdown_node(l, false).await?;
        let log = log.lock().unwrap().clone();
        assert_eq!(
            log,
            [
                "leader: drained",
                "bootstrap: drained",
                "join: drained",
                "server",
                "pools",
                "root: drained"
            ]
        );
        Ok(())
    });
    sim.run()
}
