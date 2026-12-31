//! How a server goes: killed, stopped, or leaving, and what its cluster and its own
//! caller see of it (`server.md` §9.7, `config.md` §9.9; rulings M4d-Q106, Q107).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_gossip::MemberStatus;
use kiyome_rpc::CallError;
use support::{
    Cluster, NodeOpts, Result, addr, archive_with, enc, heal, host, isolate, kv_set,
    longest_default_read, node_uuid, rpc, sim, snapshot_call, snapshot_header, transfer_leader,
    wait_until, within,
};
use tokio::time::Instant;
use tracing::Level;
use unsu_rpc::NO_LEADER;
use unsu_state::KvRead as _;
use unsu_structs::{DirEntry, KVSRequest, KeyRequest};

const S: Duration = Duration::from_secs(1);
/// ruling M4c-Q139: 3 × `election_timeout_max`, 2 s at `raft_multiplier` 1.
const BOUND: Duration = Duration::from_secs(6);
/// config.md §9.9: the drain time by default.
const DRAIN: Duration = Duration::from_secs(5);

/// The most a call takes: the hold of rpc.md §9.3 on the server asked and on the leader it is
/// forwarded to, 7 s each, and a wait of 0.1 s.
const HELD: Duration = Duration::from_millis(14_500);

type Steps = Arc<Mutex<Vec<String>>>;

/// How many WARN and INFO lines say that a leave has not seen its removal.
fn unseen(logs: &support::capture::Logs) -> [usize; 2] {
    [Level::WARN, Level::INFO].map(|l| logs.count(l, "operator raft list-peers"))
}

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

/// Sets `key` on host `i` over RPC.
async fn set(i: usize, key: &str) -> std::result::Result<Vec<u8>, CallError> {
    let body = enc(&KVSRequest {
        op: "set".into(),
        dir_ent: DirEntry {
            key: key.into(),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    });
    rpc(&addr(i), "KVS.Apply", &body).await
}

/// Reads `k` on host `i` over RPC, changed by `f`.
async fn get(i: usize, f: impl FnOnce(&mut KeyRequest)) -> std::result::Result<Vec<u8>, CallError> {
    let mut r = KeyRequest {
        key: "k".into(),
        ..KeyRequest::default()
    };
    f(&mut r);
    rpc(&addr(i), "KVS.Get", &enc(&r)).await
}

fn text(e: CallError) -> String {
    match e {
        CallError::Remote(text) => text,
        e => e.to_string(),
    }
}

/// Sets `<prefix>0`..`<prefix>19` on host `i` over RPC, all at once; the keys it acknowledged.
fn burst(i: usize, prefix: &'static str) -> tokio::task::JoinHandle<Vec<String>> {
    tokio::spawn(async move {
        let sets: Vec<_> = (0..20)
            .map(|n| {
                let key = format!("{prefix}{n}");
                tokio::spawn(async move { set(i, &key).await.ok().map(|_| key) })
            })
            .collect();
        let mut acknowledged = Vec::new();
        for set in sets {
            acknowledged.extend(set.await.unwrap());
        }
        acknowledged
    })
}

/// Clients that write, read consistently and read consistently with a wait, on each of `hosts`,
/// every 20 ms, until told to stop.
struct Load {
    stop: Arc<AtomicBool>,
    clients: Vec<tokio::task::JoinHandle<()>>,
    /// The host and the key of each acknowledged write.
    acknowledged: Arc<Mutex<Vec<(usize, String)>>>,
    /// The host and the text of each request that failed.
    errors: Arc<Mutex<Vec<(usize, String)>>>,
    /// The longest a request took.
    longest: Arc<Mutex<Duration>>,
}

impl Load {
    fn start(hosts: &[usize]) -> Self {
        let mut load = Self {
            stop: Arc::default(),
            clients: Vec::new(),
            acknowledged: Arc::default(),
            errors: Arc::default(),
            longest: Arc::default(),
        };
        for (i, kind) in hosts.iter().flat_map(|i| (0..3).map(|k| (*i, k))) {
            let (stop, acknowledged) = (Arc::clone(&load.stop), Arc::clone(&load.acknowledged));
            let (errors, longest) = (Arc::clone(&load.errors), Arc::clone(&load.longest));
            load.clients.push(tokio::spawn(async move {
                for n in 0.. {
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    let start = Instant::now();
                    let done = if kind == 0 {
                        let key = format!("s{i}/{n}");
                        let done = set(i, &key).await;
                        if done.is_ok() {
                            acknowledged.lock().unwrap().push((i, key));
                        }
                        done
                    } else {
                        get(i, |r| {
                            r.require_consistent = true;
                            if kind == 2 {
                                r.min_query_index = 1 << 40;
                                r.max_query_time = 100_000_000;
                            }
                        })
                        .await
                    };
                    if let Err(e) = done {
                        errors.lock().unwrap().push((i, text(e)));
                    }
                    let took = start.elapsed();
                    {
                        let mut longest = longest.lock().unwrap();
                        *longest = took.max(*longest);
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }));
        }
        load
    }

    /// How many writes host `i` has acknowledged.
    fn acknowledged(&self, i: usize) -> usize {
        let writes = self.acknowledged.lock().unwrap();
        writes.iter().filter(|(at, _)| *at == i).count()
    }

    /// Whether host `i` failed requests only as a server without a leader does.
    fn only_held(&self, i: usize) -> bool {
        let errors = self.errors.lock().unwrap();
        errors.iter().all(|(at, e)| *at != i || e == NO_LEADER)
    }

    /// Stops it; the acknowledged keys and the longest request.
    async fn end(self) -> Result<(Vec<String>, Duration)> {
        self.stop.store(true, Ordering::SeqCst);
        for client in self.clients {
            tokio::time::timeout(HELD, client).await??;
        }
        let keys = std::mem::take(&mut *self.acknowledged.lock().unwrap());
        let longest = *self.longest.lock().unwrap();
        Ok((keys.into_iter().map(|(_, key)| key).collect(), longest))
    }
}

/// A leadership transfer that ends without another leader, as its client goes away; the next is
/// then refused. `c` has five servers, so that the transfer waits for their leases first.
async fn failed_transfer(c: &Cluster, l: usize) -> Result {
    let s = c.server(l).unwrap();
    let transfer = tokio::spawn(async move { transfer_leader(l).await.unwrap() });
    wait_until("the transfer", || s.transferring()).await?;
    transfer.abort();
    wait_until("its end", || !s.transferring()).await?;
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
        let logs = support::capture::Logs::default();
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
        tracing::subscriber::with_default(logs.clone(), || sim.run())?;
        // Its leader stops sending to a server once it has removed it: no reason for a WARN.
        assert_eq!(unseen(&logs), [0, usize::from(leave)]);
    }
    Ok(())
}

// req: RFT-004, RFT-005
#[test]
fn a_leave_whose_removal_cannot_commit_warns() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            // The leader steps down 6 s after the cut (ruling M8-Q27): it is heard until then.
            performance: "  leave_drain_time = \"2s\"".into(),
            ..nodes(3)
        },
    );
    let logs = support::capture::Logs::default();
    sim.client("test", async move {
        let (l, followers) = up(&c).await?;
        let (f, cut) = (followers[0], followers[1]);
        // The leader has a majority with the leaving server, and none without it.
        isolate(cut, &[l, f]);
        let (steps, ended) = stop(&c, f, true);
        ended.await?;
        assert!(has(&steps, "still a member"), "{steps:?}");
        assert!(!gone(&c, &[l], f));
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    assert_eq!(unseen(&logs), [1, 0]);
    Ok(())
}

// req: RFT-004, RFT-005
#[test]
fn leaving_leader_hands_over_during_the_cooldown() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(5));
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
fn a_leaving_leader_of_three_hands_over_under_load() -> Result {
    hands_over_under_load(3)
}

// req: RFT-004, RFT-005
#[test]
fn a_leaving_leader_of_two_hands_over_under_load() -> Result {
    hands_over_under_load(2)
}

fn hands_over_under_load(n: usize) -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(n));
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        let load = Load::start(&[l, others[0]]);
        tokio::time::sleep(2 * S).await;
        assert!(load.acknowledged(l) > 20 && load.acknowledged(others[0]) > 20);
        let (steps, ended) = stop(&c, l, true);
        wait_until("the hand-over", || !steps.lock().unwrap().is_empty()).await?;
        // ruling: M4d-Q107 (amended)
        assert!(
            has(&steps, "hand-over") && !has(&steps, "leave"),
            "{steps:?}"
        );
        let new = c.leader(&others).ok_or("no other server leads")?;
        // The new leader takes writes at once, through the leaving server too.
        let before = [l, others[0]].map(|i| load.acknowledged(i));
        within(2 * S, "writes again", || {
            load.acknowledged(l) > before[0] && load.acknowledged(others[0]) > before[1]
        })
        .await?;
        assert!(load.only_held(l), "{:?}", load.errors);
        let took = ended.await?;
        // The bound, the gossip leave, and the two waits of a drain time.
        assert!(took <= BOUND + 4 * S + 2 * DRAIN, "{took:?}");
        wait_until("the rest to drop the server", || gone(&c, &others, l)).await?;
        assert_eq!(c.leader(&others), Some(new));
        assert!(load.only_held(others[0]), "{:?}", load.errors);
        let (acknowledged, longest) = load.end().await?;
        assert!(longest <= HELD, "{longest:?}");
        let snap = c.converged(&others).await?;
        for key in acknowledged {
            assert!(snap.kv_get(&key).0.is_some(), "{key} is lost");
        }
        Ok(())
    });
    sim.run()
}

// req: RFT-004, WIRE-004
#[test]
fn followers_hold_what_a_leaving_leader_refuses() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(3));
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        let (steps, ended) = stop(&c, l, true);
        let mut calls = Vec::new();
        for (round, i) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
            tokio::time::sleep(S / 5).await;
            assert!(steps.lock().unwrap().is_empty(), "{steps:?}");
            for n in 0..20 {
                let f = others[i];
                calls.push(tokio::spawn(async move {
                    set(f, &format!("s{f}/{round}/{n}")).await?;
                    get(f, |r| r.require_consistent = true).await
                }));
            }
        }
        let mut served = 0;
        for call in calls {
            match call.await? {
                Ok(_) => served += 1,
                // An election that takes longer than the hold.
                Err(e) => assert_eq!(text(e), NO_LEADER),
            }
        }
        assert!(served > 0);
        ended.await?;
        Ok(())
    });
    sim.run()
}

// req: RFT-004, RFT-005
#[test]
fn two_of_three_that_leave_together_do_not_lead() -> Result {
    two_leave(3)
}

// req: RFT-004, RFT-005
#[test]
fn two_of_five_that_leave_together_do_not_lead() -> Result {
    two_leave(5)
}

/// The leader and a follower leave within a second. openraft draws the election timeouts from an
/// unseeded source, so the runs differ also in who could win.
fn two_leave(servers: usize) -> Result {
    for apart in [0, 200, 400, 600, 800, 990] {
        let mut sim = sim(120);
        let c = Cluster::start_nodes(&mut sim, &nodes(servers));
        sim.client("test", async move {
            let (l, followers) = up(&c).await?;
            let (f, stay) = (followers[0], &followers[1..]);
            let mut metrics = c.server(f).unwrap().metrics();
            let (_, first) = stop(&c, l, true);
            tokio::time::sleep(Duration::from_millis(apart)).await;
            let (_, second) = stop(&c, f, true);
            let led = tokio::spawn(async move {
                let led = metrics.wait_for(|m| m.current_leader == Some(m.id));
                led.await.is_ok()
            });
            wait_until("a leader that stays", || c.leader(stay).is_some()).await?;
            assert!(stay.contains(&c.leader(stay).unwrap()), "{apart} ms");
            c.propose(stay, kv_set("during", b"v".to_vec())).await?;
            first.await?;
            second.await?;
            assert!(!led.await?, "{apart} ms: the leaving follower led");
            wait_until("both to be out", || gone(&c, stay, l) && gone(&c, stay, f)).await?;
            c.propose(stay, kv_set("after", b"v".to_vec())).await?;
            Ok(())
        });
        sim.run()?;
    }
    Ok(())
}

// req: RFT-004, RFT-005
#[test]
fn a_server_that_left_comes_back_without_an_election() {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(3));
    let cc = c.clone();
    sim.client("test", async move {
        let (l, followers) = up(&c).await?;
        // Not the first host: the others join through it, and it joins nobody.
        let f = *followers.iter().max().unwrap();
        let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != f).collect();
        let before = c.server(l).unwrap().metrics().borrow().current_term;
        c.shutdown_node(f, true).await?;
        wait_until("the rest to drop the server", || gone(&c, &rest, f)).await?;
        c.restart_node(f);
        wait_until("the server to start", || c.starts(f) == 2).await?;
        within(10 * S, "it to be back", || {
            !gone(&c, &rest, f) && c.leader(&c.all()).is_some()
        })
        .await?;
        tokio::time::sleep(5 * S).await;
        assert_eq!(c.leader(&c.all()), Some(l));
        let term = c.server(f).unwrap().metrics().borrow().current_term;
        assert_eq!(term, before);
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004, RFT-005
#[test]
fn an_abandoned_leave_hands_over_all_the_same() {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(3));
    let cc = c.clone();
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        let s = c.server(l).unwrap();
        let leave = tokio::spawn(c.node(l).unwrap().shutdown(true));
        wait_until("the hand-over", || s.transferring()).await?;
        leave.abort();
        assert!(leave.await.unwrap_err().is_cancelled());
        // It sends no heartbeats, though the transfer has ended (ruling M4d-Q107).
        assert!(!s.transferring());
        within(BOUND, "another leader", || c.leader(&others).is_some()).await?;
        // The process then exits; it comes back as it was.
        drop(s);
        c.crash(l);
        c.restart_node(l);
        wait_until("the server to start", || c.starts(l) == 2).await?;
        c.propose(&c.all(), kv_set("after", b"v".to_vec())).await?;
        c.converged(&c.all()).await?;
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004, WIRE-004
#[test]
fn a_leaving_leader_answers_as_a_server_without_one() -> Result {
    let mut sim = sim(60);
    // Nobody else can lead, and it could commit all of this.
    let c = Cluster::start_nodes(&mut sim, &nodes(1));
    sim.client("test", async move {
        up(&c).await?;
        set(1, "k").await?;
        // A blocking query from before the leave wakes at its own time.
        let blocked = tokio::spawn(get(1, |r| {
            r.min_query_index = 1 << 40;
            r.max_query_time = 2_000_000_000;
        }));
        tokio::time::sleep(S / 10).await;
        let start = Instant::now();
        let (steps, ended) = stop(&c, 1, true);
        wait_until("the hand-over", || has(&steps, "hand-over")).await?;
        let write = tokio::spawn(async { set(1, "late").await });
        let read = tokio::spawn(get(1, |r| r.require_consistent = true));
        // rpc.md §9.11: no hold.
        let archive = archive_with(1, &[("restored".into(), b"v".to_vec())]);
        let header = snapshot_header(1, false, "");
        let (reply, _) = snapshot_call(&addr(1), &header, Some(&archive), true).await?;
        assert_eq!(reply.error, NO_LEADER);
        // It confirms no leadership.
        get(1, |_| ()).await?;
        assert!(start.elapsed() < S, "{:?}", start.elapsed());
        blocked.await??;
        assert!(start.elapsed() < 3 * S, "{:?}", start.elapsed());
        for held in [write, read] {
            match held.await? {
                Err(CallError::Remote(e)) => assert_eq!(e, NO_LEADER),
                other => panic!("{other:?}"),
            }
        }
        // rpc.md §9.3: the hold.
        assert!(start.elapsed() >= 7 * S && start.elapsed() < 8 * S);
        ended.await?;
        Ok(())
    });
    sim.run()
}

// req: RFT-004, WIRE-004
#[test]
fn a_leave_does_not_hold_default_reads() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            performance: "raft_multiplier = 5".into(),
            ..nodes(3)
        },
    );
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        let (steps, ended) = stop(&c, l, true);
        // ruling: M5-Q38. On the leader until another one leads, on the other to the end.
        let handed = || !steps.lock().unwrap().is_empty();
        let (here, through) = tokio::try_join!(
            longest_default_read(l, handed),
            longest_default_read(others[0], || ended.is_finished())
        )?;
        assert!(has(&steps, "hand-over"), "{steps:?}");
        assert!(here <= S / 5 && through <= S / 5, "{here:?} {through:?}");
        Ok(())
    });
    sim.run()
}

/// A leader begins to leave `leave` after the start of a transfer whose client goes away at
/// `reset`; default reads through a follower meanwhile. One simulation per test, for `rpc`'s pool.
fn leaves_after_a_transfer(leave: Duration, reset: Duration) -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            performance: "raft_multiplier = 5".into(),
            ..nodes(5)
        },
    );
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        let start = Instant::now();
        let transfer = tokio::spawn(async move { transfer_leader(l).await.is_ok() });
        tokio::time::sleep_until(start + leave).await;
        let (steps, ended) = stop(&c, l, true);
        let early = async {
            tokio::time::sleep_until(start + reset).await;
            transfer.abort();
            Result::Ok(())
        };
        // ruling: M5-Q38. The last answer is older than the lease of 10 s when the leave's own
        // transfer begins.
        let (longest, ()) = tokio::try_join!(
            longest_default_read(others[0], || ended.is_finished()),
            early
        )?;
        assert!(has(&steps, "hand-over"), "{steps:?}");
        assert!(longest <= S / 5, "{longest:?}");
        Ok(())
    });
    sim.run()
}

// req: RFT-004, WIRE-004
#[test]
fn a_late_leave_during_a_transfer_that_ends_early_holds_no_reads() -> Result {
    leaves_after_a_transfer(S * 10, S * 103 / 10)
}

// req: RFT-004, WIRE-004
#[test]
fn an_early_leave_during_a_transfer_that_ends_early_holds_no_reads() -> Result {
    leaves_after_a_transfer(S / 2, S * 103 / 10)
}

// req: RFT-004, WIRE-004
#[test]
fn a_leader_that_leaves_without_its_quorum_is_none() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &nodes(3));
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        isolate(l, &others);
        tokio::time::sleep(5 * S / 2).await;
        let (steps, ended) = stop(&c, l, true);
        // ruling: M5-Q38. The pause of the heartbeats is not why it hears nobody.
        tokio::time::sleep(S).await;
        assert!(steps.lock().unwrap().is_empty(), "{steps:?}");
        let named: String = support::call(&addr(l), "Status.Leader").await;
        assert_eq!(named, "");
        ended.await?;
        Ok(())
    });
    sim.run()
}

// req: RFT-004, RFT-005
#[test]
fn a_leave_waits_for_a_running_transfer() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &nodes(5));
    sim.client("test", async move {
        let (l, others) = up(&c).await?;
        let s = c.server(l).unwrap();
        let running = tokio::spawn(async move { transfer_leader(l).await.unwrap() });
        wait_until("the transfer", || s.transferring()).await?;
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
fn a_leave_at_the_default_multiplier() -> Result {
    for leader in [false, true] {
        let mut sim = sim(240);
        let opts = NodeOpts {
            performance: "raft_multiplier = 5".into(), // config.md §9.7
            ..nodes(3)
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        sim.client("test", async move {
            let (l, followers) = up(&c).await?;
            c.propose(&c.all(), kv_set("before", b"v".to_vec())).await?;
            let leaving = if leader { l } else { followers[0] };
            let rest: Vec<usize> = c.all().into_iter().filter(|i| *i != leaving).collect();
            let (steps, ended) = stop(&c, leaving, true);
            let took = ended.await?;
            assert!(
                has(&steps, "hand-over") && has(&steps, "leave"),
                "{steps:?}"
            );
            // ruling M4c-Q139: at most 3 × 10 s for the transfer; the rest as at multiplier 1.
            assert!(took <= 5 * BOUND + 11 * S + 2 * DRAIN, "{took:?}");
            wait_until("the rest to drop the server", || gone(&c, &rest, leaving)).await?;
            c.wait_leader(&rest).await?;
            c.propose(&rest, kv_set("after", b"v".to_vec())).await?;
            assert!(
                rest.iter()
                    .all(|i| status(&c, *i, leaving) == Some(MemberStatus::Left))
            );
            let snap = c.converged(&rest).await?;
            assert!(snap.kv_get("before").0.is_some());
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
        let logs = support::capture::Logs::default();
        sim.client("test", async move {
            c.started().await?;
            tokio::time::sleep(5 * S).await;
            let (steps, ended) = stop(&c, 1, true);
            let took = ended.await?;
            assert!(has(&steps, "hand-over") && has(&steps, last), "{steps:?}");
            assert!(took < DRAIN, "{took:?}");
            Ok(())
        });
        tracing::subscriber::with_default(logs.clone(), || sim.run())?;
        assert_eq!(unseen(&logs), [0, 0]);
    }
    Ok(())
}

// req: RFT-004, RFT-005
#[test]
fn a_leader_that_cannot_hand_over_leaves_after_the_bound() -> Result {
    let mut sim = sim(120);
    let logs = support::capture::Logs::default();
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
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    // It still led the others when it went.
    assert_eq!(unseen(&logs), [1, 0]);
    Ok(())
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

// req: RFT-004, FSM-2
#[test]
fn a_raft_that_stops_on_its_own_reaches_fatal() -> Result {
    let mut sim = sim(60);
    let opts = NodeOpts {
        hcl: "raft_snapshot_threshold = 10".into(),
        ..nodes(1)
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    sim.client("test", async move {
        up(&c).await?;
        let node = c.node(1).unwrap();
        // Directories where the next pairs go: a pair that can neither be written nor removed
        // stops Raft (lib.rs, "State size").
        for n in 0..100 {
            std::fs::create_dir(c.snapshots(1).join(format!("{n:020}.snap.tmp")))?;
        }
        let mut fatal = node.fatal();
        for n in 0..20 {
            // The last ones find Raft gone.
            let _ = node
                .server()
                .propose(kv_set(&format!("k{n}"), b"v".to_vec()))
                .await;
        }
        tokio::time::timeout(S, fatal.wait_for(Option::is_some)).await??;
        assert_eq!(node.server().halted(), None);
        let reason = fatal.borrow().clone().unwrap();
        assert!(reason.starts_with("Raft stopped: "), "{reason}");
        // The shutdown that follows keeps the reason.
        drop(node);
        c.shutdown_node(1, false).await?;
        assert_eq!(fatal.borrow().as_deref(), Some(&*reason));
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn an_ordered_shutdown_is_not_fatal() -> Result {
    for leave in [true, false] {
        let mut sim = sim(60);
        let c = Cluster::start_nodes(&mut sim, &nodes(3));
        sim.client("test", async move {
            let (l, _) = up(&c).await?;
            let fatal = c.node(l).unwrap().fatal();
            c.shutdown_node(l, leave).await?;
            assert_eq!(*fatal.borrow(), None, "leave: {leave}");
            Ok(())
        });
        sim.run()?;
    }
    Ok(())
}
