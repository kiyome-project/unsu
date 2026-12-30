//! A leadership transfer reaches the server that it names, and stops writes for a short time only
//! (`http-api.md` §7.3; rulings M8-Q7, Q8, Q20).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::similar_names
)] // test-only crate

mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_raft::openraft::ServerState;
use kiyome_rpc::{CallError, ClientTls, EMPTY_MAP, Pool, PoolConfig, Preamble, TurmoilNet};
use support::{
    Cluster, ELECTION_MAX, NodeOpts, Opts, Result, addr, enc, host, isolate, kv_set, node_id,
    node_uuid, rpc, transfer_to, wait_until, within,
};
use tokio::time::Instant;
use unsu_rpc::{Elect, Request};
use unsu_state::KvRead as _;
use unsu_structs::go::Bytes;
use unsu_structs::{
    DCSpecificRequest, DirEntry, IndexedDirEntries, KVSRequest, KeyRequest,
    RaftConfigurationResponse,
};

const S: Duration = Duration::from_secs(1);
/// ruling: M8-Q20: for the probe, and again for the election.
const TARGET_WAIT: Duration = Duration::from_secs(5);
/// What the links, the polls of a test and a follower that sends a held call again add.
const SLACK: Duration = Duration::from_millis(700);
/// http-api.md §7.3
const TIMEOUT: &str = "leadership transfer timeout";
/// Each call takes some of these, so that a test can step in between.
const LATENCY: Duration = Duration::from_millis(30);

fn sim(seed: u64) -> turmoil::Sim<'static> {
    turmoil::Builder::new()
        .simulation_duration(600 * S)
        .tick_duration(Duration::from_millis(1))
        .min_message_latency(LATENCY)
        .max_message_latency(LATENCY)
        .rng_seed(seed)
        .build()
}

fn opts(multiplier: u32) -> Opts {
    Opts {
        performance: format!("raft_multiplier = {multiplier}"),
        ..Opts::default()
    }
}

fn uuid(i: usize, n: usize) -> String {
    uuid::Uuid::from_u128(node_id(i, n)).to_string()
}

fn but(c: &Cluster, not: usize) -> Vec<usize> {
    c.all().into_iter().filter(|i| *i != not).collect()
}

fn set(key: &str, value: &str) -> Vec<u8> {
    enc(&KVSRequest {
        // Only if there is none: a write that is done twice would say so.
        op: "cas".into(),
        dir_ent: DirEntry {
            key: key.into(),
            value: Some(Bytes(value.into())),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    })
}

/// Clients that write on each of `hosts` all the time, and a look at who leads in which term.
struct Writers {
    stop: Arc<AtomicBool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    acknowledged: Arc<Mutex<Vec<String>>>,
    /// When the last write was acknowledged, and the longest time without one.
    gap: Arc<Mutex<(Instant, Duration)>>,
}

impl Writers {
    fn start(c: &Cluster, hosts: &[usize]) -> Self {
        let mut w = Self {
            stop: Arc::default(),
            tasks: Vec::new(),
            acknowledged: Arc::default(),
            gap: Arc::new(Mutex::new((Instant::now(), Duration::ZERO))),
        };
        for (i, k) in hosts.iter().flat_map(|i| (0..3).map(|k| (*i, k))) {
            let (stop, acknowledged) = (Arc::clone(&w.stop), Arc::clone(&w.acknowledged));
            let gap = Arc::clone(&w.gap);
            w.tasks.push(tokio::spawn(async move {
                for n in 0.. {
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    let key = format!("s{i}/{k}/{n}");
                    let done = rpc(&addr(i), "KVS.Apply", &set(&key, "v")).await;
                    if done.is_ok_and(|reply| reply == [0xc3]) {
                        acknowledged.lock().unwrap().push(key);
                        let mut gap = gap.lock().unwrap();
                        *gap = (Instant::now(), gap.0.elapsed().max(gap.1));
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }));
        }
        let (stop, c) = (Arc::clone(&w.stop), c.clone());
        w.tasks.push(tokio::spawn(async move {
            let mut leaders: BTreeMap<u64, u128> = BTreeMap::new();
            while !stop.load(Ordering::SeqCst) {
                for i in c.running() {
                    let Some(s) = c.server(i) else { continue };
                    let m = s.metrics().borrow().clone();
                    if m.state == ServerState::Leader {
                        assert_eq!(*leaders.entry(m.current_term).or_insert(m.id), m.id);
                    }
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }));
        w
    }

    /// Stops them. Every server of `on` has each acknowledged write; the longest time without one.
    async fn end(self, c: &Cluster, on: &[usize]) -> Result<Duration> {
        self.stop.store(true, Ordering::SeqCst);
        let stopped = Instant::now();
        for task in self.tasks {
            task.await?;
        }
        let state = c.converged(on).await?;
        let keys = std::mem::take(&mut *self.acknowledged.lock().unwrap());
        assert!(keys.len() > 100, "{}", keys.len());
        for key in keys {
            assert!(state.kv_get(&key).0.is_some(), "{key} is lost");
        }
        let (last, longest) = *self.gap.lock().unwrap();
        Ok(longest.max(stopped.saturating_duration_since(last)))
    }
}

async fn up(c: &Cluster, lease: Duration) -> Result<usize> {
    c.started().await?;
    let l = c.wait_leader(&c.all()).await?;
    known(c, l).await?;
    // Its own lease since its election, which a transfer would wait for.
    tokio::time::sleep(lease).await;
    Ok(l)
}

/// Waits until every server follows `l`.
async fn known(c: &Cluster, l: usize) -> Result {
    wait_until("all to know the leader", || {
        let id = c.server(l).map(|s| s.metrics().borrow().id);
        let leader = |i: usize| c.server(i)?.metrics().borrow().current_leader;
        c.running().into_iter().all(|i| leader(i) == id)
    })
    .await
}

fn term(c: &Cluster, i: usize) -> u64 {
    c.server(i).unwrap().metrics().borrow().current_term
}

/// Each server in turn is named, `times` in all, and leads each time. How long each took.
fn named(n: usize, multiplier: u32, times: usize, writes: bool) -> Vec<Duration> {
    let all = Arc::new(Mutex::new(Vec::new()));
    let took = Arc::clone(&all);
    let lease = multiplier * ELECTION_MAX;
    let mut sim = sim(n as u64);
    let c = Cluster::start(&mut sim, n, &opts(multiplier));
    sim.client("test", async move {
        let mut l = up(&c, lease).await?;
        let writers = writes.then(|| Writers::start(&c, &c.all()));
        for turn in 0..times {
            // A follower and the leader are asked in turn.
            let x = l % n + 1;
            let asked = if turn % 2 == 0 { l } else { x };
            let start = Instant::now();
            transfer_to(asked, Some(&uuid(x, n))).await??;
            took.lock().unwrap().push(start.elapsed());
            let s = c.server(l).unwrap();
            assert_eq!(s.metrics().borrow().current_leader, Some(node_id(x, n)));
            known(&c, x).await?;
            assert_eq!(c.leader(&c.all()), Some(x));
            l = x;
        }
        if let Some(writers) = writers {
            let longest = writers.end(&c, &c.all()).await?;
            // With more than three voters the leases of the others have to end first.
            let bound = if n > 3 { lease + 2 * SLACK } else { 2 * SLACK };
            assert!(longest <= bound, "{longest:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
    std::mem::take(&mut *all.lock().unwrap())
}

// req: RFT-001, RFT-005, CLI-001
#[test]
fn the_named_server_leads() {
    // `rpc`'s pool is per thread, and does not outlive its simulation.
    for (n, multiplier) in [(2, 1), (3, 1), (3, 5), (5, 1), (5, 5)] {
        let took = std::thread::spawn(move || named(n, multiplier, 20, false));
        let took = took.join().unwrap();
        assert_eq!(took.len(), 20);
        let bound = if n > 3 {
            // The leases of the others, and the one `heartbeat_interval` that a request can be
            // under way.
            multiplier * (ELECTION_MAX + Duration::from_millis(100)) + SLACK
        } else {
            // The leader's own.
            multiplier * ELECTION_MAX + SLACK
        };
        assert!(
            took.iter().all(|t| *t <= bound),
            "{n} {multiplier}: {took:?}"
        );
    }
}

// req: RFT-001, RFT-005, RFT-003
#[test]
fn writes_survive_a_transfer() {
    for (n, multiplier) in [(3, 1), (3, 5), (5, 1), (5, 5)] {
        let took = std::thread::spawn(move || named(n, multiplier, 10, true));
        assert_eq!(took.join().unwrap().len(), 10);
    }
}

/// The links of `x` hold what is sent, in both directions: a process that is stopped.
fn freeze(c: &Cluster, x: usize) {
    for i in but(c, x) {
        turmoil::hold(host(x), host(i));
    }
}

// req: RFT-001, RFT-005, RFT-003
#[test]
fn a_target_frozen_before_the_transfer_costs_no_write() {
    for multiplier in [1, 5] {
        let run = std::thread::spawn(move || {
            let lease = multiplier * ELECTION_MAX;
            let mut sim = sim(1);
            let c = Cluster::start(&mut sim, 3, &opts(multiplier));
            sim.client("test", async move {
                let l = up(&c, lease).await?;
                let x = l % 3 + 1;
                let rest = but(&c, x);
                let writers = Writers::start(&c, &rest);
                tokio::time::sleep(S).await;
                let before = term(&c, l);
                freeze(&c, x);
                let start = Instant::now();
                let id = uuid(x, 3);
                let second = async {
                    tokio::time::sleep(S).await;
                    let asked = Instant::now();
                    let refused = transfer_to(l, None).await?;
                    Result::Ok((refused, asked.elapsed()))
                };
                let (refused, second) = tokio::join!(transfer_to(l, Some(&id)), second);
                assert_eq!(refused?, Err(TIMEOUT.into()));
                // One call at a time asks the voters.
                let (refused, at_once) = second?;
                let running = "another leadership transfer is in progress";
                assert_eq!(refused, Err(running.into()));
                assert!(at_once <= SLACK, "{at_once:?}");
                let took = start.elapsed();
                assert!(
                    took >= TARGET_WAIT && took <= TARGET_WAIT + SLACK,
                    "{took:?}"
                );
                assert_eq!((c.leader(&rest), term(&c, l)), (Some(l), before));
                let longest = writers.end(&c, &rest).await?;
                assert!(longest <= SLACK, "{longest:?}");
                Ok(())
            });
            sim.run().unwrap();
        });
        run.join().unwrap();
    }
}

// req: RFT-001, RFT-005, RFT-003
#[test]
fn a_target_frozen_after_its_answer_stops_writes_for_a_bound() {
    for (n, multiplier) in [(3, 1), (3, 5), (5, 1), (5, 5)] {
        let run = std::thread::spawn(move || {
            let lease = multiplier * ELECTION_MAX;
            let mut sim = sim(1);
            let c = Cluster::start(&mut sim, n, &opts(multiplier));
            sim.client("test", async move {
                let l = up(&c, lease).await?;
                let x = l % n + 1;
                let rest = but(&c, x);
                let writers = Writers::start(&c, &rest);
                tokio::time::sleep(S).await;
                let s = c.server(l).unwrap();
                let start = Instant::now();
                let asked =
                    tokio::spawn(async move { transfer_to(l, Some(&uuid(x, n))).await.unwrap() });
                while !s.transferring() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                freeze(&c, x);
                let refused = asked.await?;
                assert!(refused.is_err(), "{refused:?}");
                let pause = if n > 3 {
                    lease + multiplier * Duration::from_millis(100)
                } else {
                    Duration::ZERO
                };
                let took = start.elapsed();
                assert!(took <= pause + TARGET_WAIT + SLACK, "{took:?}");
                assert!(!s.transferring());
                // The writes go on; the server that was asked acts on it once it runs again.
                tokio::time::sleep(S).await;
                for i in &rest {
                    turmoil::release(host(x), host(*i));
                }
                tokio::time::sleep(3 * lease).await;
                let longest = writers.end(&c, &c.all()).await?;
                eprintln!("LONGEST n={n} multiplier={multiplier}: {longest:?}, answer {took:?} {refused:?}");
                assert!(longest <= pause + TARGET_WAIT + 2 * SLACK, "{longest:?}");
                Ok(())
            });
            sim.run().unwrap();
        });
        run.join().unwrap();
    }
}

// req: RFT-001, RFT-005
#[test]
fn a_target_that_is_behind_gets_the_log_first() {
    let mut sim = sim(1);
    let c = Cluster::start(&mut sim, 3, &opts(1));
    sim.client("test", async move {
        let l = up(&c, ELECTION_MAX).await?;
        let x = l % 3 + 1;
        // Shorter than its election timeout.
        turmoil::hold(host(l), host(x));
        let start = Instant::now();
        let big = vec![b'v'; 400_000];
        for n in 0..5 {
            c.propose(&[l], kv_set(&format!("k{n}"), big.clone()))
                .await?;
        }
        assert!(start.elapsed() < S, "{:?}", start.elapsed());
        let applied = |i: usize| c.server(i).unwrap().metrics().borrow().last_applied;
        assert!(applied(x) < applied(l));
        turmoil::release(host(l), host(x));
        transfer_to(l, Some(&uuid(x, 3))).await??;
        known(&c, x).await?;
        let state = c.converged(&c.all()).await?;
        assert!((0..5).all(|n| state.kv_get(&format!("k{n}")).0.is_some()));
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-001, RFT-005, CLI-001
#[test]
fn a_target_that_is_down_leaves_the_leader() {
    let mut sim = sim(1);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 3,
            hcl: "autopilot {\n  cleanup_dead_servers = false\n}".into(),
            ..NodeOpts::default()
        },
    );
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        known(&c, l).await?;
        tokio::time::sleep(5 * S).await;
        let x = l % 3 + 1;
        let rest = but(&c, x);
        let id = node_uuid(x).to_string();
        let before = term(&c, l);
        c.crash(x);
        wait_until("the crash", || c.server(x).is_none()).await?;
        // http-api.md §7.3: first the timeout, then as an unknown server once gossip knows.
        assert_eq!(transfer_to(l, Some(&id)).await?, Err(TIMEOUT.into()));
        c.propose(&rest, kv_set("k", b"v".to_vec())).await?;
        let unknown = format!("Could not find address for server id {id}");
        let start = Instant::now();
        loop {
            let at = Instant::now();
            let e = transfer_to(l, Some(&id)).await?.unwrap_err();
            if e == unknown {
                assert!(at.elapsed() <= SLACK, "{:?}", at.elapsed());
                break;
            }
            assert_eq!(e, TIMEOUT);
            assert!(start.elapsed() < 60 * S);
        }
        assert_eq!((c.leader(&rest), term(&c, l)), (Some(l), before));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-001, RFT-005
#[test]
fn a_target_that_stops_after_its_answer_ends_the_transfer() {
    let mut sim = sim(1);
    let nodes = NodeOpts {
        n: 5,
        performance: "raft_multiplier = 1".into(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &nodes);
    sim.client("test", async move {
        let l = up(&c, ELECTION_MAX).await?;
        let x = l % 5 + 1;
        let s = c.server(l).unwrap();
        let id = node_uuid(x).to_string();
        let asked = tokio::spawn(async move { transfer_to(l, Some(&id)).await.unwrap() });
        wait_until("the pause", || s.transferring()).await?;
        let start = Instant::now();
        c.shutdown_node(x, false).await?;
        assert_eq!(asked.await?, Err(TIMEOUT.into()));
        // The leases, and not the 5 s for a target that hangs.
        assert!(
            start.elapsed() <= ELECTION_MAX + SLACK,
            "{:?}",
            start.elapsed()
        );
        assert_eq!(c.leader(&but(&c, x)), Some(l));
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-001, RFT-005
#[test]
fn a_foreign_elect_is_refused() {
    let mut sim = sim(1);
    let nodes = NodeOpts {
        n: 3,
        performance: "raft_multiplier = 1".into(),
        start_after: [0, 0, 0, 10].map(Duration::from_secs).to_vec(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &nodes);
    c.add_node(&mut sim, &nodes);
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&[1, 2, 3]).await?;
        wait_until("the group", || {
            let group = |i| c.server(i).and_then(|s| s.group());
            [1, 2, 3].into_iter().all(|i| group(i).is_some())
        })
        .await?;
        let x = l % 3 + 1;
        let before = term(&c, l);
        let group = u128::from_be_bytes(c.server(l).unwrap().group().unwrap());
        let elect = move |leader: u128, term: u64| {
            let (leader, now) = (leader.to_be_bytes(), true);
            Request::UnsuElect(Elect { leader, term, now })
                .encode()
                .unwrap()
        };
        let own = node_uuid(l).as_u128();
        let call = |to: usize, target: String| async move {
            let sent = elect(own, before);
            match rpc(&addr(to), &format!("Unsu.Elect{target}"), &sent).await {
                Err(CallError::Remote(e)) => e,
                other => panic!("{other:?}"),
            }
        };
        let id = node_uuid(x).as_u128();
        // The error of an unknown method (rpc.md §9.2).
        let unknown = "rpc: can't find service Unsu.Elect";
        assert_eq!(call(x, String::new()).await, unknown);
        for target in [
            format!("@{:032x}{id:032x}", group + 1),
            format!("@{group:032x}{:032x}", id + 100),
        ] {
            assert_eq!(call(x, target.clone()).await, format!("{unknown}{target}"));
        }
        // unsu text
        let leader = format!("@{group:032x}{:032x}", node_uuid(l).as_u128());
        assert_eq!(
            call(l, leader).await,
            "this server cannot take the leadership"
        );
        // ruling: M8-Q25: nor by a voter for anybody but its leader now, under a steady load.
        let writers = Writers::start(&c, &[1, 2, 3]);
        for group in [group, 0] {
            let method = format!("Unsu.Elect@{group:032x}{id:032x}");
            for sent in [
                elect(node_uuid(6 - l - x).as_u128(), before),
                elect(id, before),
                elect(0, before),
                elect(own, before - 1),
                elect(own, before + 1),
                vec![0xc3],
                vec![0x80],
                vec![0xc0],
            ] {
                let answer = rpc(&addr(x), &method, &sent).await;
                assert!(matches!(answer, Err(CallError::Remote(_))), "{answer:?}");
            }
        }
        tokio::time::sleep(2 * ELECTION_MAX).await;
        let longest = writers.end(&c, &[1, 2, 3]).await?;
        assert!(longest <= SLACK, "{longest:?}");
        assert_eq!((c.leader(&[1, 2, 3]), term(&c, x)), (Some(l), before));
        // The fourth server is a learner until it has been healthy for 10 s.
        let id = node_uuid(4);
        wait_until("the learner", || {
            c.server(4).is_some_and(|s| s.group().is_some())
        })
        .await?;
        let learner = format!("@{group:032x}{:032x}", id.as_u128());
        assert_eq!(
            call(4, learner).await,
            "this server cannot take the leadership"
        );
        let unknown = format!("Could not find address for server id {id}");
        assert_eq!(transfer_to(l, Some(&id.to_string())).await?, Err(unknown));
        tokio::time::sleep(2 * ELECTION_MAX).await;
        assert_eq!((c.leader(&c.all()), term(&c, x)), (Some(l), before));
        // ruling: M4d-Q95: a leader that has lost its group ID sends zeros.
        let method = format!("Unsu.Elect@{:032x}{:032x}", 0, node_uuid(x).as_u128());
        rpc(&addr(x), &method, &elect(own, before)).await?;
        wait_until("the election", || term(&c, x) > before).await
    });
    sim.run().unwrap();
}

// req: RFT-001, WIRE-006, SEC-001
#[test]
fn only_a_server_certificate_hands_over() {
    // As for Raft (rpc.md §8.3): a client agent has a certificate of the same CA.
    let pki = support::Pki::new();
    let hcl = pki.hcl("verify_incoming = true\n    verify_server_hostname = true");
    let certs = ["client.dc1.consul", "server.dc1.consul"].map(|name| pki.client(name));
    let mut sim = sim(1);
    // Each Raft connection has a TLS handshake over slow links.
    let c = Cluster::start(&mut sim, 3, &Opts { hcl, ..opts(5) });
    sim.client("test", async move {
        let l = up(&c, Duration::ZERO).await?;
        let x = l % 3 + 1;
        let before = term(&c, l);
        // These servers have no gossip, and so no group ID.
        let target = format!("@{:032x}{:032x}", 0, node_id(x, 3));
        let elect = Request::UnsuElect(Elect {
            leader: node_id(l, 3).to_be_bytes(),
            term: before,
            now: true,
        });
        let sent = elect.encode().unwrap();
        let [client, server] = certs.map(|config| {
            let mut cfg = PoolConfig::new(Preamble {
                tls: Some(ClientTls {
                    byte: Some(0x03),
                    config,
                    server_name: "server.dc1.consul".try_into().unwrap(),
                }),
                byte: 0x04,
            });
            cfg.header_options = kiyome_codec::Options::consul();
            Pool::new(TurmoilNet, cfg)
        });
        let method = format!("Unsu.Elect{target}");
        let refused = client.call(&addr(x), &method, &sent).await;
        let unknown = format!("rpc: can't find service {method}");
        assert!(
            matches!(&refused, Err(CallError::Remote(e)) if *e == unknown),
            "{refused:?}"
        );
        // Nor may it say that a write was forwarded.
        let method_kv = format!("KVS.Apply{target}");
        let refused = client.call(&addr(x), &method_kv, &EMPTY_MAP).await;
        assert!(
            matches!(&refused, Err(CallError::Remote(e)) if e == "No cluster leader"),
            "{refused:?}"
        );
        // What it may ask is answered.
        client.call(&addr(x), "Status.Leader", &EMPTY_MAP).await?;
        tokio::time::sleep(5 * ELECTION_MAX).await;
        assert_eq!(term(&c, x), before);
        server.call(&addr(x), &method, &sent).await?;
        wait_until("the election", || term(&c, x) > before).await?;
        drop(pki);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-001, WIRE-004
#[test]
fn the_old_leader_answers_no_consistent_read_from_the_old_state() {
    // ruling: M8-Q20. With three voters the target is asked while the leases run.
    let mut sim = sim(1);
    let c = Cluster::start(&mut sim, 3, &opts(1));
    sim.client("test", async move {
        let mut l = up(&c, ELECTION_MAX).await?;
        for turn in 0..10 {
            let x = l % 3 + 1;
            let key = format!("k{turn}");
            let written = Arc::new(AtomicBool::new(false));
            let read = {
                let (key, written) = (key.clone(), Arc::clone(&written));
                move |consistent: bool| {
                    let (key, written) = (key.clone(), Arc::clone(&written));
                    let request = enc(&KeyRequest {
                        key,
                        require_consistent: consistent,
                        ..KeyRequest::default()
                    });
                    async move {
                        let mut seen = 0;
                        while seen < 20 {
                            let new = written.load(Ordering::SeqCst);
                            let reply = rpc(&addr(l), "KVS.Get", &request).await.unwrap();
                            let reply: IndexedDirEntries =
                                kiyome_codec::from_slice(&reply).unwrap();
                            // What began after the answer to the write has it.
                            assert!(!new || reply.entries.is_some_and(|e| !e.is_empty()));
                            seen += u32::from(new);
                        }
                    }
                }
            };
            let mut readers = tokio::task::JoinSet::new();
            for n in 0..8 {
                readers.spawn(read(n % 2 == 0));
            }
            let s = c.server(x).unwrap();
            let transfer =
                tokio::spawn(async move { transfer_to(l, Some(&uuid(x, 3))).await.unwrap() });
            // As soon as it leads, before the others hear of it.
            while s.metrics().borrow().state != ServerState::Leader {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            rpc(&addr(x), "KVS.Apply", &set(&key, "new")).await?;
            written.store(true, Ordering::SeqCst);
            while let Some(done) = readers.join_next().await {
                done?;
            }
            transfer.await??;
            known(&c, x).await?;
            tokio::time::sleep(ELECTION_MAX).await;
            l = x;
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// Who is `Leader` in the Raft configuration that host `i` answers without a leader too.
async fn marked(i: usize) -> Result<Vec<String>> {
    let stale = enc(&DCSpecificRequest {
        allow_stale: true,
        ..DCSpecificRequest::default()
    });
    let reply = rpc(&addr(i), "Operator.RaftGetConfiguration", &stale).await?;
    let reply: RaftConfigurationResponse = kiyome_codec::from_slice(&reply)?;
    let servers = reply.servers.unwrap_or_default();
    Ok(servers
        .into_iter()
        .filter(|s| s.leader)
        .map(|s| s.id)
        .collect())
}

// req: RFT-001, CLI-001
#[test]
fn a_leader_without_a_quorum_is_not_marked() {
    // http-api.md §7.3; ruling: M8-Q8
    let mut sim = sim(1);
    let c = Cluster::start(&mut sim, 5, &opts(1));
    sim.client("test", async move {
        let l = up(&c, ELECTION_MAX).await?;
        let own = uuid(l, 5);
        assert_eq!(marked(l).await?, std::slice::from_ref(&own));
        let s = c.server(l).unwrap();
        let x = l % 5 + 1;
        let transfer =
            tokio::spawn(async move { transfer_to(l, Some(&uuid(x, 5))).await.unwrap() });
        wait_until("the transfer", || s.transferring()).await?;
        // Past the age at which a leader that hears nobody is none.
        tokio::time::sleep(Duration::from_millis(2_050)).await;
        assert_eq!(marked(l).await?, std::slice::from_ref(&own));
        transfer.await??;
        known(&c, x).await?;
        assert_eq!(marked(l).await?, [uuid(x, 5)]);
        isolate(x, &but(&c, x));
        assert_eq!(marked(x).await?, [uuid(x, 5)]);
        tokio::time::sleep(ELECTION_MAX + SLACK).await;
        assert_eq!(marked(x).await?, [] as [String; 0]);
        Ok(())
    });
    sim.run().unwrap();

    std::thread::spawn(|| {
        let mut sim = self::sim(1);
        let c = Cluster::start(&mut sim, 1, &opts(1));
        sim.client("test", async move {
            up(&c, ELECTION_MAX).await?;
            tokio::time::sleep(3 * ELECTION_MAX).await;
            let id = c.server(1).unwrap().metrics().borrow().id;
            assert_eq!(marked(1).await?, [uuid::Uuid::from_u128(id).to_string()]);
            // The pool of this thread is used.
            rpc(&addr(1), "Status.Leader", &EMPTY_MAP).await?;
            within(S, "it leads", || c.leader(&[1]) == Some(1)).await
        });
        sim.run().unwrap();
    })
    .join()
    .unwrap();
}
