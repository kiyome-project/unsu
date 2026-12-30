//! Three in-process servers on turmoil with `Bootstrap::Members` (spec 08 §2, M4-Q15; RFT-001,
//! RFT-002, RFT-003, WIRE-004, ARC-7).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::time::Duration;

use kiyome_core::Clock as _;
use kiyome_raft::openraft::ServerState;
use kiyome_rpc::CallError;
use serde::de::DeserializeOwned;
use support::{
    Cluster, ELECTION_MAX, ELECTION_MIN, Opts, Pki, Raw, TICK, addr, call, enc, heal, isolate,
    kv_set, random, raw, register, rpc, sim, wait_until,
};
use unsu_fsm::{Applied, STATE_FULL};
use unsu_server::ProposeError;
use unsu_server::raft::{MAX_ENTRY, UNSU_RAFT_FRAME};
use unsu_state::KvRead as _;
use unsu_structs::{DirEntry, KVSRequest, RegisterRequest, Session, SessionRequest};

const SECOND: u64 = 1_000_000_000;

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

/// The others of `all` but `i`.
fn but(c: &Cluster, i: usize) -> Vec<usize> {
    c.all().into_iter().filter(|j| *j != i).collect()
}

/// The highest-numbered host that does not lead.
fn follower(c: &Cluster, leader: usize) -> usize {
    c.all().into_iter().rev().find(|i| *i != leader).unwrap()
}

/// Session entries: register `n1`, create session `s1` with `LockDelay` 10 s, lock
/// `k` with it, destroy it.
fn session_entries() -> Vec<Vec<u8>> {
    let session = |op: &str| {
        raw(
            3,
            &enc(&SessionRequest {
                op: op.into(),
                session: Session {
                    id: "s1".into(),
                    node: "n1".into(),
                    lock_delay: 10_000_000_000,
                    ..Session::default()
                },
                ..SessionRequest::default()
            }),
        )
    };
    let register = raw(
        0,
        &enc(&RegisterRequest {
            node: "n1".into(),
            address: "192.0.2.1".into(),
            ..RegisterRequest::default()
        }),
    );
    let lock = raw(
        2,
        &enc(&KVSRequest {
            op: "lock".into(),
            dir_ent: DirEntry {
                key: "k".into(),
                session: "s1".into(),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        }),
    );
    vec![register, session("create"), lock, session("destroy")]
}

// req: RFT-001, ARC-7
#[test]
fn followers_apply_the_leaders_time() {
    let mut sim = sim(120);
    let opts = Opts {
        offsets: vec![0, 3, -7],
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let s = c.server(leader).unwrap();
        let other = c.all().into_iter().find(|i| *i != leader).unwrap();
        assert_eq!(
            c.server(other)
                .unwrap()
                .propose(kv_set("k", b"v".to_vec()))
                .await,
            Err(ProposeError::NotLeader {
                leader: Some(addr(leader))
            })
        );
        // M4-Q7: the leader stamps its wall time; its clock does not move.
        let t = u64::try_from(c.clock(leader).now().as_nanosecond())?;
        for e in session_entries() {
            s.propose(e).await?;
        }
        c.converged(&c.all()).await?;
        for i in c.all() {
            let snap = c.server(i).unwrap().reader().snapshot();
            assert!(snap.kv_lock_delayed("k", t + 9 * SECOND), "s{i}");
            assert!(!snap.kv_lock_delayed("k", t + 10 * SECOND), "s{i}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002, RFT-003, WIRE-004
#[test]
fn lagging_follower_catches_up_from_a_consul_format_snapshot() {
    let mut sim = sim(300);
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let lag = follower(&c, leader);
        let rest = but(&c, lag);
        isolate(lag, &rest);
        for i in 0..50 {
            c.propose(&rest, kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        c.purged_past(&rest, lag).await?;
        heal(lag, &rest);
        let data = c.converged(&c.all()).await?;
        assert!(data.kv_get("k49").0.is_some());
        assert!(c.server(lag).unwrap().metrics().borrow().snapshot.is_some());
        // Its purge waits for the installed pair (ruling M4d-Q84), and then runs.
        wait_until("the follower's purge", || {
            let s = c.server(lag).unwrap();
            s.metrics().borrow().purged.is_some()
        })
        .await?;

        let mut snaps: Vec<_> = std::fs::read_dir(c.snapshots(lag))?
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "snap"))
            .collect();
        snaps.sort();
        let newest = snaps.last().unwrap();
        // snapshot.md §2: a Consul archive whose Configuration lists the voters.
        let archive = kiyome_snapshot::read_archive(std::fs::File::open(newest)?)?;
        assert_eq!(archive.meta.configuration.servers.len(), 3);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002, RFT-003
#[test]
fn a_long_snapshot_to_a_returning_voter_costs_no_election() {
    // ruling: M4d-Q114: openraft sends a server no heartbeat while a snapshot to it is in flight.
    let mut sim = sim(300);
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        // Many round trips, not many bytes, make the transfer long.
        chunk_bytes: Some(256),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let back = follower(&c, leader);
        let rest = but(&c, back);
        let last = c.server(back).unwrap().metrics().borrow().last_log_index;
        c.crash(back);
        wait_until("crash", || !c.running().contains(&back)).await?;
        c.propose(&rest, kv_set("pad", random(1, 512 << 10)))
            .await?;
        for i in 0..50 {
            c.propose(&rest, kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        wait_until("a purge past the log of the server that is down", || {
            let purged = |i: &usize| c.server(*i).unwrap().metrics().borrow().purged;
            rest.iter().all(|i| purged(i).map(|p| p.index) > last)
        })
        .await?;
        // The term and the leader that host `i` sees.
        let state = |i: usize| {
            let m = c.server(i).unwrap().metrics();
            let m = m.borrow();
            (m.current_term, m.current_leader)
        };
        let before = state(leader);
        c.restart(back);
        c.started().await?;
        let start = turmoil::elapsed();
        let installed = || {
            let s = c.server(back).unwrap();
            s.reader().snapshot().kv_get("k49").0.is_some()
        };
        wait_until("the install or an election", || {
            installed() || state(leader) != before
        })
        .await?;
        let took = turmoil::elapsed().checked_sub(start).unwrap();
        for i in c.all() {
            assert_eq!(state(i), before, "server {i} after {took:?}");
        }
        // openraft's leader lease is the largest election timeout, and the timer comes on top.
        assert!(took > 2 * ELECTION_MAX, "{took:?}");
        c.converged(&c.all()).await?;
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-003, FSM-2
#[test]
fn a_failed_install_leaves_a_server_that_starts_again() {
    // ruling: M4d-Q84: an install that cannot be written purges nothing.
    let mut sim = sim(300);
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        for i in 0..15 {
            c.propose(&c.all(), kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        c.converged(&c.all()).await?;
        let lag = follower(&c, leader);
        let rest = but(&c, lag);
        isolate(lag, &rest);
        for i in 15..65 {
            c.propose(&rest, kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        c.purged_past(&rest, lag).await?;
        // No pair can be written, as on a full disk.
        let (dir, away) = (c.snapshots(lag), c.dir(lag).join("away"));
        std::fs::rename(&dir, &away)?;
        heal(lag, &rest);
        wait_until("a failed install", || {
            c.server(lag).unwrap().halted().is_some()
        })
        .await?;
        let reason = c.server(lag).unwrap().halted().unwrap();
        assert!(reason.contains("snapshot install failed"), "{reason}");
        c.crash(lag);
        wait_until("crash", || !c.running().contains(&lag)).await?;
        std::fs::rename(&away, &dir)?;
        c.restart(lag);
        c.started().await?;
        let data = c.converged(&c.all()).await?;
        assert!(data.kv_get("k64").0.is_some());
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-003, ARC-6
#[test]
fn state_over_the_snapshot_limits_is_not_built_and_the_cluster_runs_on() {
    // ruling: M4d-Q77: limits of 1 unit and 1 byte make every state too large to save, so no
    // build is triggered: no server stops, the log keeps growing, by refused writes too (ruling
    // M4d-Q100), and each server logs one ERROR per threshold of entries.
    let logs = support::capture::Logs::default();
    let mut sim = sim(120);
    let tiny = unsu_fsm::RestoreLimits {
        archive: kiyome_snapshot::Limits {
            state_bin: 1,
            small_member: 1,
        },
        max_elements: 1,
        decoded_bytes: 1,
        max_structs: usize::MAX,
        max_depth: usize::MAX,
    };
    let opts = Opts {
        hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
        snapshot_limits: Some(tiny),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let applied = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let seen = std::sync::Arc::clone(&applied);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&c.all()).await?;
        // Past the first threshold of 10 entries.
        for i in 0..12 {
            let entry = kv_set(&format!("k{i}"), b"v".to_vec());
            let refused = c.propose(&c.all(), entry).await?.applied;
            assert_eq!(refused, Applied::Error(STATE_FULL.into()));
        }
        c.converged(&c.all()).await?;
        for i in c.all() {
            let s = c.server(i).unwrap();
            assert_eq!(s.halted(), None, "s{i}");
            let m = s.metrics();
            let m = m.borrow();
            assert!(m.snapshot.is_none() && m.purged.is_none(), "s{i}: {m:?}");
            let next = m.last_applied.map_or(0, |l| l.index + 1);
            seen.fetch_max(next, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run().unwrap());
    let refused = logs
        .lines()
        .iter()
        .filter(|l| l.contains("snapshot not built"))
        .count();
    // Once per threshold crossing: no more than one per 10 entries on each server. The size
    // check runs on a real thread, so not every server's need be done when the client ends.
    let crossings = applied.load(std::sync::atomic::Ordering::SeqCst) / 10;
    assert!(
        (1..=3 * crossings).contains(&(refused as u64)),
        "{refused} refusals, {crossings} crossings: {:?}",
        logs.lines()
    );
}

// req: RFT-001, WIRE-004
#[test]
fn status_peers_follow_the_raft_configuration_order() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        // ruling: M4c-Q27: ascending node ID; s3 has the lowest.
        let order = vec![addr(3), addr(2), addr(1)];
        for i in c.all() {
            assert_eq!(call::<Vec<String>>(&addr(i), "Status.Peers").await, order);
            assert_eq!(
                call::<String>(&addr(i), "Status.Leader").await,
                addr(leader)
            );
        }
        let rest = but(&c, leader);
        isolate(leader, &rest);
        wait_until("a new leader", || {
            c.leader(&rest).is_some_and(|l| l != leader)
        })
        .await?;
        // rpc.md §9.15: the same on every server, unchanged by the leader change.
        for i in c.all() {
            assert_eq!(call::<Vec<String>>(&addr(i), "Status.Peers").await, order);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-001, RFT-003
#[test]
fn crashed_server_recovers_from_disk() {
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&c.all()).await?;
        for i in 0..20 {
            c.propose(&c.all(), kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        c.crash(2);
        wait_until("crash", || !c.running().contains(&2)).await?;
        let rest = but(&c, 2);
        for i in 20..30 {
            c.propose(&rest, kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        c.restart(2);
        c.started().await?;
        let data = c.converged(&c.all()).await?;
        assert!((0..30).all(|i| data.kv_get(&format!("k{i}")).0.is_some()));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-001
#[test]
fn a_new_leader_is_logged_on_each_server() {
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let (cc, logs) = (c.clone(), support::capture::Logs::default());
    let seen = logs.clone();
    let named = move |l: usize| {
        let (id, address) = (uuid::Uuid::from_u128(support::node_id(l, 3)), addr(l));
        let line = |t: &String| {
            t.contains("new Raft leader") && t.contains(&id.to_string()) && t.contains(&address)
        };
        seen.lines().iter().filter(|t| line(t)).count()
    };
    sim.client("test", async move {
        c.started().await?;
        let old = c.wait_leader(&c.all()).await?;
        wait_until("three lines", || named(old) >= 3).await?;
        c.crash(old);
        let rest = but(&c, old);
        let new = c.wait_leader(&rest).await?;
        wait_until("two lines", || named(new) >= 2).await?;
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
}

// req: RFT-001
#[test]
fn isolated_leader_cannot_commit() {
    let mut sim = sim(300);
    let timeout = 2 * ELECTION_MIN;
    let opts = Opts {
        propose_timeout: Some(timeout),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let old = c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("before", b"v".to_vec())).await?;
        let rest = but(&c, old);
        isolate(old, &rest);
        let start = tokio::time::Instant::now();
        // ruling: M4c-Q30.
        let lost = c
            .server(old)
            .unwrap()
            .propose(kv_set("lost", b"x".to_vec()))
            .await;
        assert_eq!(lost, Err(ProposeError::Timeout));
        assert!(
            start.elapsed() <= timeout + ELECTION_MIN,
            "{:?}",
            start.elapsed()
        );

        wait_until("a new leader", || c.leader(&rest).is_some_and(|l| l != old)).await?;
        for i in 0..5 {
            c.propose(&rest, kv_set(&format!("k{i}"), b"v".to_vec()))
                .await?;
        }
        heal(old, &rest);
        let data = c.converged(&c.all()).await?;
        assert!(data.kv_get("lost").0.is_none());
        assert!(data.kv_get("k4").0.is_some());
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002
#[test]
fn large_writes_replicate_under_the_frame_limit() {
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let lag = follower(&c, leader);
        let rest = but(&c, lag);
        isolate(lag, &rest);
        let value = vec![b'x'; 3 << 20];
        for i in 0..20 {
            c.propose(&rest, kv_set(&format!("k{i}"), value.clone()))
                .await?;
        }
        c.frames(lag).lock().unwrap().clear();
        heal(lag, &rest);
        c.converged(&c.all()).await?;
        // ruling: M4c-Q29: the AppendEntries partial send keeps each frame under the cap.
        let frames = c.frames(lag).lock().unwrap().clone();
        let max = frames.iter().copied().max().unwrap();
        assert!(max <= UNSU_RAFT_FRAME, "{max}");
        let large = frames.iter().filter(|n| **n >= 3 << 20).count();
        assert!(large >= 20, "{large} frames with an entry: {frames:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002, WIRE-004, SEC-001
#[test]
fn raft_runs_over_tls_with_verify_server_hostname() {
    // ruling: M4c-Q22: with verify_server_hostname, Raft peers present a certificate for
    // server.<dc>.<domain>; verify_incoming is off, so the listener must still ask for it.
    let pki = Pki::new();
    let hcl = pki.hcl("verify_server_hostname = true");
    let mut sim = sim(120);
    let c = Cluster::start(
        &mut sim,
        3,
        &Opts {
            hcl,
            ..Opts::default()
        },
    );
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), kv_set("k", b"v".to_vec())).await?;
        let data = c.converged(&c.all()).await?;
        assert!(data.kv_get("k").0.is_some());
        // Without verify_incoming a plain 0x04 session is still served.
        assert_eq!(call::<Vec<String>>(&addr(1), "Status.Peers").await.len(), 3);
        drop(pki);
        Ok(())
    });
    sim.run().unwrap();
}

// req: KV-001, ARC-7
#[test]
fn lock_delay_check_sees_every_applied_entry() {
    lock_after_unapplied_destroy(None);
}

// req: KV-001, ARC-7
#[test]
fn lock_delay_check_waits_for_a_timed_out_entry() {
    // No read guard covers a destroy whose propose timed out; the check still waits for it.
    // The leader stays isolated for the timeout plus 10 ticks, under `ELECTION_MIN`, so the
    // followers elect no new leader that would drop the destroy.
    lock_after_unapplied_destroy(Some(ELECTION_MIN * 4 / 5));
}

/// Session A holds `k` with `LockDelay` 10 s. A's destroy is in the isolated leader's log and
/// not applied when B's lock arrives; with `timeout`, its propose has already timed out.
fn lock_after_unapplied_destroy(timeout: Option<Duration>) {
    let mut sim = sim(120);
    let opts = Opts {
        propose_timeout: timeout,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let to = addr(leader);
        let s = c.server(leader).unwrap();
        s.propose(raw(
            0,
            &enc(&RegisterRequest {
                node: "n1".into(),
                address: "192.0.2.1".into(),
                ..RegisterRequest::default()
            }),
        ))
        .await?;
        let create = |lock_delay: i64| {
            enc(&SessionRequest {
                op: "create".into(),
                session: Session {
                    node: "n1".into(),
                    lock_delay,
                    ..Session::default()
                },
                ..SessionRequest::default()
            })
        };
        let lock = |session: &str| {
            enc(&KVSRequest {
                op: "lock".into(),
                dir_ent: DirEntry {
                    key: "k".into(),
                    session: session.into(),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            })
        };
        let held: String = de(&rpc(&to, "Session.Apply", &create(10_000_000_000)).await?);
        let other: String = de(&rpc(&to, "Session.Apply", &create(0)).await?);
        assert!(de::<bool>(&rpc(&to, "KVS.Apply", &lock(&held)).await?));

        // A's destroy is in the leader's log and not applied when B's lock arrives.
        let followers = but(&c, leader);
        isolate(leader, &followers);
        let destroy = raw(
            3,
            &enc(&SessionRequest {
                op: "destroy".into(),
                session: Session {
                    id: held.clone(),
                    ..Session::default()
                },
                ..SessionRequest::default()
            }),
        );
        let proposer = s.clone();
        let destroyed = tokio::spawn(async move { proposer.propose(destroy).await });
        wait_until("the destroy in the log", || {
            let m = s.metrics().borrow().clone();
            m.last_log_index > m.last_applied.map(|id| id.index)
        })
        .await?;
        let destroyed = match timeout {
            Some(_) => {
                assert_eq!(destroyed.await?, Err(ProposeError::Timeout));
                None
            }
            None => Some(destroyed),
        };
        let (to2, body) = (to.clone(), lock(&other));
        let locked = tokio::spawn(async move { rpc(&to2, "KVS.Apply", &body).await });
        tokio::time::sleep(10 * TICK).await;
        heal(leader, &followers);

        // server.md §6.3: the destroy's delay refuses the lock. ruling: M4c-Q63.
        assert!(!de::<bool>(&locked.await??));
        if let Some(destroyed) = destroyed {
            destroyed.await??;
        }
        let data = c.converged(&c.all()).await?;
        assert_eq!(data.kv_get("k").0.unwrap().session, "");
        Ok(())
    });
    sim.run().unwrap();
}

// req: KV-001, RFT-001
#[test]
fn deposed_leader_does_not_refuse_from_stale_state() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let old = c.wait_leader(&c.all()).await?;
        let to = addr(old);
        c.server(old)
            .unwrap()
            .propose(raw(
                0,
                &enc(&RegisterRequest {
                    node: "n1".into(),
                    address: "192.0.2.1".into(),
                    ..RegisterRequest::default()
                }),
            ))
            .await?;
        let session = |op: &str, id: &str, lock_delay: i64| {
            enc(&SessionRequest {
                op: op.into(),
                session: Session {
                    id: id.into(),
                    node: "n1".into(),
                    lock_delay,
                    ..Session::default()
                },
                ..SessionRequest::default()
            })
        };
        let lock = |id: &str| {
            enc(&KVSRequest {
                op: "lock".into(),
                dir_ent: DirEntry {
                    key: "k".into(),
                    session: id.into(),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            })
        };
        let held: String =
            de(&rpc(&to, "Session.Apply", &session("create", "", 10_000_000_000)).await?);
        let other: String = de(&rpc(&to, "Session.Apply", &session("create", "", 0)).await?);
        assert!(de::<bool>(&rpc(&to, "KVS.Apply", &lock(&held)).await?));
        let destroyed: String =
            de(&rpc(&to, "Session.Apply", &session("destroy", &held, 0)).await?);
        assert_eq!(destroyed, "");
        c.converged(&c.all()).await?;

        // The followers elect a new leader; the old one still believes it leads (ruling
        // M4c-Q30: openraft 0.9 has no check-quorum step-down).
        let followers = but(&c, old);
        isolate(old, &followers);
        let new = c.wait_leader(&followers).await?;
        let state = c.server(old).unwrap().metrics().borrow().state;
        assert_eq!(state, ServerState::Leader);

        // ruling: M4c-Q79: no refusal from its own state, which may be stale; a follower
        // answers `NotLeader` before any check.
        let follower = followers.into_iter().find(|i| *i != new).unwrap();
        let mut checked = false;
        let r = c
            .server(follower)
            .unwrap()
            .propose_checked(kv_set("k3", b"v".to_vec()), |_, _| {
                checked = true;
                Ok::<(), ()>(())
            })
            .await;
        assert!(matches!(r, Err(ProposeError::NotLeader { .. })), "{r:?}");
        assert!(!checked);
        // The internal `NotLeader` reaches no client: the old leader holds the call until
        // `rpc_hold_timeout` (rpc.md §9.3; ruling M4c-Q61, Q72), and the follower forwards it
        // to the new leader, which checks its own state (rpc.md §9.4).
        let unknown = session("destroy", "4f6d2b1a-0000-4000-8000-00000000abcd", 0);
        for (method, body) in [
            ("KVS.Apply", lock(&other)),
            ("Session.Apply", unknown.clone()),
        ] {
            match rpc(&to, method, &body).await {
                Err(CallError::Remote(e)) => assert_eq!(e, "No cluster leader", "{method}"),
                other => panic!("{method}: {other:?}"),
            }
        }
        let follower = addr(follower);
        // server.md §6.3: the held session's delay, on the fake clock that does not move.
        let locked: bool = de(&rpc(&follower, "KVS.Apply", &lock(&other)).await?);
        assert!(!locked);
        // rpc.md §9.16 k: an unknown ID answers "".
        let destroyed: String = de(&rpc(&follower, "Session.Apply", &unknown).await?);
        assert_eq!(destroyed, "");
        heal(old, &but(&c, old));
        Ok(())
    });
    sim.run().unwrap();
}

fn session_op(op: &str, id: &str, lock_delay: i64) -> Vec<u8> {
    enc(&SessionRequest {
        op: op.into(),
        session: Session {
            id: id.into(),
            node: "n1".into(),
            lock_delay,
            ..Session::default()
        },
        ..SessionRequest::default()
    })
}

fn kv_op(op: &str, key: &str, id: &str) -> Vec<u8> {
    enc(&KVSRequest {
        op: op.into(),
        dir_ent: DirEntry {
            key: key.into(),
            session: id.into(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    })
}

/// Starts the cluster and puts `k` in a destroyed session's lock delay, on a fake clock that
/// does not move (server.md §6.3). Returns the leader and a lock of `k` by another session,
/// which the leader refuses.
async fn refused_lock(c: &Cluster) -> support::Result<(usize, Vec<u8>)> {
    c.started().await?;
    let leader = c.wait_leader(&c.all()).await?;
    let to = addr(leader);
    c.propose(&c.all(), register("n1")).await?;
    let held: String = de(&rpc(
        &to,
        "Session.Apply",
        &session_op("create", "", 10_000_000_000),
    )
    .await?);
    let other: String = de(&rpc(&to, "Session.Apply", &session_op("create", "", 0)).await?);
    assert!(de::<bool>(
        &rpc(&to, "KVS.Apply", &kv_op("lock", "k", &held)).await?
    ));
    rpc(&to, "Session.Apply", &session_op("destroy", &held, 0)).await?;
    Ok((leader, kv_op("lock", "k", &other)))
}

/// Sends 20 copies of the refused `lock` to `to` at once.
fn refused_locks(to: &str, lock: &[u8]) -> Vec<tokio::task::JoinHandle<bool>> {
    (0..20)
        .map(|_| {
            let (to, body) = (to.to_owned(), lock.to_vec());
            tokio::spawn(async move { de::<bool>(&rpc(&to, "KVS.Apply", &body).await.unwrap()) })
        })
        .collect()
}

// req: KV-001, ARC-7
#[test]
fn refused_writes_hold_the_lane_one_round_each() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, lock) = refused_lock(&c).await?;
        let to = addr(leader);
        // `r`: one set alone, on a warm pool.
        let start = tokio::time::Instant::now();
        rpc(&to, "KVS.Apply", &kv_op("set", "r", "")).await?;
        let r = start.elapsed();
        let locks = refused_locks(&to, &lock);
        // The locks hold the lane when the set arrives.
        tokio::time::sleep(2 * TICK).await;
        let start = tokio::time::Instant::now();
        rpc(&to, "KVS.Apply", &kv_op("set", "s", "")).await?;
        let took = start.elapsed();
        // It queued behind the locks: alone it takes `r`.
        assert!(took >= 5 * r, "{took:?}, r {r:?}");
        // ruling: M4c-Q100: each refusal holds the lane for one round.
        assert!(took <= 22 * r, "{took:?}, r {r:?}");
        for l in locks {
            assert!(!l.await?);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: KV-001, ARC-7
#[test]
fn write_reset_while_queued_in_the_lane_still_applies() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, lock) = refused_lock(&c).await?;
        let to = addr(leader);
        let mut raw = Raw::open(&to).await?;
        let locks = refused_locks(&to, &lock);
        // The locks hold the lane when the set arrives.
        tokio::time::sleep(2 * TICK).await;
        raw.send("KVS.Apply", &kv_op("set", "s", "")).await?;
        // ruling: M4c-Q89: the reset drops the call, not the write, which keeps its place in
        // the lane (M4c-Q63).
        raw.reset();
        for l in locks {
            assert!(!l.await?);
        }
        let s = c.server(leader).unwrap();
        wait_until("the set", || s.reader().snapshot().kv_get("s").0.is_some()).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-002, RFT-006
#[test]
fn slow_link_commits_within_the_append_entries_deadline() {
    // openraft uses its heartbeat interval as each `AppendEntries` deadline: 100 ms at
    // `raft_multiplier` 1 (rulings M4c-Q13, Q29, M4d-Q69). A 30 ms link (a 60 ms round trip)
    // fits it; the 20 ms of M4d-Q68 did not. turmoil models latency, not bandwidth, so the
    // entry's size is incidental: a small one takes as long.
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(120))
        .tick_duration(TICK)
        .min_message_latency(Duration::from_millis(30))
        .max_message_latency(Duration::from_millis(30))
        .rng_seed(7)
        .build();
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&c.all()).await?;
        // ruling: M4c-Q29: one entry near the largest proposed.
        let value = vec![b'x'; MAX_ENTRY - (4 << 10)];
        c.propose(&c.all(), kv_set("big", value)).await?;
        let s = c.converged(&c.all()).await?;
        assert!(s.kv_get("big").0.is_some());
        Ok(())
    });
    sim.run().unwrap();
}
