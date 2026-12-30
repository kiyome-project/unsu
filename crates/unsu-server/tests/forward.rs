//! Leader forwarding, the no-leader hold and stale reads on three servers (`rpc.md` §9.3,
//! §9.4, §9.16 g; rulings M4c-Q59 to Q62, Q72, Q73; WIRE-004, ARC-7).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kiyome_raft::openraft::ServerState;
use kiyome_rpc::{CallError, EMPTY_MAP, Pool, PoolConfig, Preamble, TurmoilNet};
use serde::de::DeserializeOwned;
use support::{
    Cluster, ELECTION_MAX, Opts, Raw, Result, TICK, addr, enc, heal, isolate, kv_set,
    longest_default_read, register, rpc, sim, snapshot_call, snapshot_header, transfer_leader,
    wait_until,
};
use tokio::time::Instant;
use unsu_rpc::LISTENER_BUDGET;
use unsu_state::KvRead as _;
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, IndexedDirEntries, IndexedSessions, KVSRequest, KeyRequest, RaftStats, Session,
    SessionRequest, SessionSpecificRequest,
};

/// "At once": within this of the send, on a pool already used.
const AT_ONCE: Duration = Duration::from_millis(10);
/// `performance.rpc_hold_timeout` by default (config.md §5.7).
const HOLD: Duration = Duration::from_secs(7);
/// openraft's heartbeat at `raft_multiplier` 1 (rulings M4c-Q13, M4d-Q69); `Cluster::start` runs
/// no contact ticker, so this is a follower's contact cadence here.
const HEARTBEAT: Duration = Duration::from_millis(100);
/// rpc.md §9.3: the `No cluster leader` error.
const NO_LEADER: &str = "No cluster leader";
/// rpc.md §9.4: the follower's one prefix.
const PREFIX: &str = "rpc error making call: ";
/// rpc.md §4: the empty-map body of an error reply.
const EMPTY: [u8; 1] = [0x80];

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

fn nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap()
}

/// Asserts `took` is `d` up to `d + 10 * TICK + extra`.
fn at(took: Duration, d: Duration, extra: Duration) {
    assert!(
        took >= d && took <= d + 10 * TICK + extra,
        "{took:?}, not {d:?}"
    );
}

fn kvs(op: &str, key: &str, session: &str) -> Vec<u8> {
    enc(&KVSRequest {
        op: op.into(),
        dir_ent: DirEntry {
            key: key.into(),
            session: session.into(),
            value: Some(Bytes(b"v".to_vec())),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    })
}

fn get(key: &str, f: impl FnOnce(&mut KeyRequest)) -> Vec<u8> {
    let mut r = KeyRequest {
        key: key.into(),
        ..KeyRequest::default()
    };
    f(&mut r);
    enc(&r)
}

fn stale(r: &mut KeyRequest) {
    r.allow_stale = true;
}

fn consistent(r: &mut KeyRequest) {
    r.require_consistent = true;
}

fn session(op: &str, id: &str) -> Vec<u8> {
    enc(&SessionRequest {
        op: op.into(),
        session: Session {
            id: id.into(),
            node: "n1".into(),
            ..Session::default()
        },
        ..SessionRequest::default()
    })
}

/// Calls `method` on host `i` and returns the reply and how long it took.
async fn timed(
    i: usize,
    method: &str,
    body: &[u8],
) -> (std::result::Result<Vec<u8>, CallError>, Duration) {
    let start = Instant::now();
    let reply = rpc(&addr(i), method, body).await;
    (reply, start.elapsed())
}

/// The `Error` of a refused call.
async fn refused(i: usize, method: &str, body: &[u8]) -> String {
    match rpc(&addr(i), method, body).await {
        Err(CallError::Remote(e)) => e,
        other => panic!("{method} on s{i}: {other:?}"),
    }
}

fn turmoil_ip(i: usize) -> IpAddr {
    turmoil::lookup(support::host(i))
}

/// The `0x04` connections host `to` accepted from host `from`.
fn sessions_from(c: &Cluster, to: usize, from: usize) -> usize {
    let ip = turmoil_ip(from);
    // rpc.md §1: 0x04 is the msgpack-RPC yamux session.
    c.accepted(to)
        .iter()
        .filter(|(p, b)| *p == ip && *b == 0x04)
        .count()
}

/// Starts the cluster, waits for a leader known to all, registers `n1`, and opens the test
/// pool to every host. Returns the leader and a follower.
async fn up(c: &Cluster) -> Result<(usize, usize)> {
    c.started().await?;
    let leader = c.wait_leader(&c.all()).await?;
    c.propose(&c.all(), register("n1")).await?;
    wait_until("every server to know the leader", || {
        c.all()
            .iter()
            .all(|i| c.server(*i).and_then(|s| s.leader_addr()) == Some(addr(leader)))
    })
    .await?;
    c.converged(&c.all()).await?;
    let caught_up = |i: &usize| c.server(*i).is_some_and(|s| s.caught_up());
    wait_until("every server to catch up", || c.all().iter().all(caught_up)).await?;
    // For that each follower asks the leader once (ruling M8-Q9), on a session that is not counted.
    c.forget_sessions();
    for i in c.all() {
        rpc(&addr(i), "Status.Leader", &EMPTY_MAP).await?;
    }
    let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
    Ok((leader, follower))
}

/// Whether host `i`'s state holds `key`.
fn has(c: &Cluster, i: usize, key: &str) -> bool {
    c.server(i)
        .unwrap()
        .reader()
        .snapshot()
        .kv_get(key)
        .0
        .is_some()
}

fn but(c: &Cluster, i: usize) -> Vec<usize> {
    c.all().into_iter().filter(|j| *j != i).collect()
}

fn current_leader(c: &Cluster, i: usize) -> Option<u128> {
    c.server(i).unwrap().metrics().borrow().current_leader
}

// req: WIRE-004, ARC-7
#[test]
fn follower_forwards_a_write_to_the_leader() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        // rpc.md §5.1: `set` answers false.
        let set: bool = de(&rpc(&addr(f), "KVS.Apply", &kvs("set", "k", "")).await?);
        assert!(!set);
        assert!(has(&c, leader, "k"));
        // rpc.md §9.4 `par 20`.
        let writes: Vec<_> = (0..20)
            .map(|i| {
                tokio::spawn(async move {
                    rpc(&addr(f), "KVS.Apply", &kvs("set", &format!("p{i}"), "")).await
                })
            })
            .collect();
        for w in writes {
            let answered: bool = de(&w.await??);
            assert!(!answered);
        }
        for i in 0..5 {
            let reply: IndexedDirEntries =
                de(&rpc(&addr(f), "KVS.Get", &get(&format!("p{i}"), |_| {})).await?);
            assert_eq!(reply.entries.unwrap().len(), 1);
        }
        // rpc.md §9.4: one session per follower and leader; ruling: M4c-Q60.
        assert_eq!(sessions_from(&c, leader, f), 1, "{:?}", c.accepted(leader));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn forwarded_write_reply_is_the_leaders_endpoint_reply() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (_, f) = up(&c).await?;
        // ruling: M4c-Q64: the leader's endpoint reply, nothing else in the body.
        let cas: bool = de(&rpc(&addr(f), "KVS.Apply", &kvs("cas", "c", "")).await?);
        assert!(cas);
        let id: String = de(&rpc(&addr(f), "Session.Apply", &session("create", "")).await?);
        assert_eq!(id.len(), 36, "{id}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn forwarded_error_has_one_prefix() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        // rpc.md §9.4 run I3.
        let destroy = session("destroy", "");
        assert_eq!(
            refused(f, "Session.Apply", &destroy).await,
            format!("{PREFIX}Must provide ID")
        );
        assert_eq!(
            refused(leader, "Session.Apply", &destroy).await,
            "Must provide ID"
        );
        // rpc.md §9.12: the unknown session's text.
        let unknown = "4f6d2b1a-0000-4000-8000-00000000abcd";
        assert_eq!(
            refused(f, "KVS.Apply", &kvs("lock", "l", unknown)).await,
            format!("{PREFIX}raft apply failed: invalid session \"{unknown}\"")
        );
        Ok(())
    });
    sim.run().unwrap();
}

/// A default `KVS.Get` of `a` on `f`, blocked on the current index for 4 s.
async fn blocked_get(c: &Cluster, f: usize) -> (IndexedDirEntries, Duration) {
    let index = c.server(f).unwrap().reader().snapshot().kv_get("a").1;
    let body = get("a", |r| {
        r.min_query_index = index;
        r.max_query_time = nanos(Duration::from_secs(4));
    });
    let (reply, took) = timed(f, "KVS.Get", &body).await;
    (de(&reply.unwrap()), took)
}

// req: WIRE-004, ARC-7
#[test]
fn forwarded_request_is_the_clients_request() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(f), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let (reply, took) = blocked_get(&c, f).await;
        // rpc.md §9.4, §9.5 `mix`: the leader blocked on the client's fields, with its jitter.
        at(took, Duration::from_secs(4), Duration::from_millis(250));
        // rpc.md §9.16 g: a forwarded read carries the leader's meta.
        assert!(reply.known_leader);
        assert_eq!(reply.last_contact, 0);
        // ruling: M4c-Q60: the blocking session beside the one for calls.
        assert_eq!(sessions_from(&c, leader, f), 2, "{:?}", c.accepted(leader));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn blocking_forwarded_read_does_not_delay_writes() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (_, f) = up(&c).await?;
        rpc(&addr(f), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let cc = c.clone();
        let pending = tokio::spawn(async move { blocked_get(&cc, f).await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        // rpc.md §9.4 `mix`: answered in 0.011 to 0.095 s.
        let (reply, took) = timed(f, "KVS.Apply", &kvs("set", "b", "")).await;
        reply?;
        assert!(took <= Duration::from_millis(100), "{took:?}");
        let (_, blocked) = pending.await?;
        assert!(blocked >= Duration::from_secs(4), "{blocked:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn default_read_on_a_follower_is_forwarded() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a0", "")).await?;
        // rpc.md §9.4 run A0.
        let reply: IndexedDirEntries = de(&rpc(&addr(f), "KVS.Get", &get("a0", |_| {})).await?);
        assert_eq!(reply.entries.unwrap()[0].key, "a0");
        assert_eq!(sessions_from(&c, leader, f), 1);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn session_renew_is_forwarded() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        let id: String = de(&rpc(&addr(f), "Session.Apply", &session("create", "")).await?);
        for allow_stale in [false, true] {
            let body = enc(&SessionSpecificRequest {
                session: id.clone(),
                session_id: id.clone(),
                allow_stale,
                ..SessionSpecificRequest::default()
            });
            // ruling: M4c-Q67; rpc.md §9.16 g.
            let reply: IndexedSessions = de(&rpc(&addr(f), "Session.Renew", &body).await?);
            assert!(!reply.known_leader);
            assert_eq!(reply.last_contact, 0);
            assert_eq!(reply.sessions.unwrap()[0].id, id);
        }
        assert_eq!(sessions_from(&c, leader, f), 1);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn stale_read_is_served_locally() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        // ruling: M4c-Q62; rpc.md §9.16 g.
        let (reply, took) = timed(f, "KVS.Get", &get("a", stale)).await;
        let reply: IndexedDirEntries = de(&reply?);
        assert!(took <= AT_ONCE, "{took:?}");
        assert!(reply.known_leader);
        assert!(
            reply.last_contact > 0 && reply.last_contact <= nanos(2 * HEARTBEAT),
            "{}",
            reply.last_contact
        );
        assert_eq!(sessions_from(&c, leader, f), 0);

        // rpc.md §9.3 run A2.
        isolate(f, &but(&c, f));
        tokio::time::sleep(3 * ELECTION_MAX).await;
        let (first, took) = timed(f, "KVS.Get", &get("a", stale)).await;
        let first: IndexedDirEntries = de(&first?);
        assert!(took <= AT_ONCE, "{took:?}");
        assert!(!first.known_leader);
        tokio::time::sleep(Duration::from_secs(5)).await;
        let second: IndexedDirEntries = de(&rpc(&addr(f), "KVS.Get", &get("a", stale)).await?);
        let grew = second.last_contact - first.last_contact;
        assert!(
            grew >= nanos(Duration::from_secs(5))
                && grew <= nanos(Duration::from_secs(5) + 10 * TICK),
            "{grew}"
        );
        Ok(())
    });
    sim.run().unwrap();
}

/// Crashes the leader and one follower; returns the survivor once it knows no leader.
async fn survivor(c: &Cluster) -> Result<(usize, usize)> {
    let (leader, f) = up(c).await?;
    c.crash(leader);
    c.crash(f);
    let s = c
        .all()
        .into_iter()
        .find(|i| ![leader, f].contains(i))
        .unwrap();
    wait_until("the survivor to know no leader", || {
        c.server(s).is_some_and(|_| current_leader(c, s).is_none())
    })
    .await?;
    Ok((s, f))
}

/// rpc.md §9.3 with `rpc_hold_timeout` `hold` (`performance` line `line`).
fn no_leader_with(line: &str, hold: Duration) {
    let mut sim = sim(180);
    let opts = Opts {
        performance: line.into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        let (s, _) = survivor(&c).await?;
        let mut raw = Raw::open(&addr(s)).await?;
        raw.call("Status.Leader", &EMPTY_MAP).await?;
        let calls = [
            ("KVS.Apply", kvs("set", "x", "")),
            ("KVS.Get", get("a", |_| {})),
            ("KVS.Get", get("a", consistent)),
        ];
        for (method, body) in calls {
            let start = Instant::now();
            let (error, reply) = raw.call(method, &body).await?;
            // ruling: M4c-Q61: exactly the setting.
            at(start.elapsed(), hold, Duration::ZERO);
            assert_eq!((error.as_str(), reply.as_slice()), (NO_LEADER, &EMPTY[..]));
        }
        // rpc.md §9.3: the stream stays open, and Status.* answers at once.
        let start = Instant::now();
        let (error, leader) = raw.call("Status.Leader", &EMPTY_MAP).await?;
        assert!(start.elapsed() <= AT_ONCE);
        assert_eq!((error.as_str(), de::<String>(&leader).as_str()), ("", ""));
        let start = Instant::now();
        let (_, peers) = raw.call("Status.Peers", &EMPTY_MAP).await?;
        assert!(start.elapsed() <= AT_ONCE);
        let mut peers: Vec<String> = de(&peers);
        peers.sort();
        assert_eq!(peers, c.all().into_iter().map(addr).collect::<Vec<_>>());
        let start = Instant::now();
        let (error, _) = raw.call("KVS.Get", &get("a", stale)).await?;
        assert!(start.elapsed() <= AT_ONCE);
        assert_eq!(error, "");
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-004, ARC-7
#[test]
fn no_leader_answers_the_documented_error_after_hold() {
    no_leader_with("", HOLD);
}

// req: WIRE-004, ARC-7
#[test]
fn no_leader_hold_follows_rpc_hold_timeout() {
    // rpc.md §9.3 `A4-solo-hold3-*`; one simulation per test, as the test pool is per thread.
    no_leader_with("rpc_hold_timeout = \"3s\"", Duration::from_secs(3));
}

// req: WIRE-004, ARC-7
#[test]
fn held_call_proceeds_when_a_leader_is_elected() {
    let mut sim = sim(180);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        let (s, f) = survivor(&c).await?;
        let start = Instant::now();
        let write =
            tokio::spawn(async move { rpc(&addr(s), "KVS.Apply", &kvs("set", "h", "")).await });
        tokio::time::sleep(Duration::from_secs(1)).await;
        c.restart(f);
        let set: bool = de(&write.await??);
        let took = start.elapsed();
        // ruling: M4c-Q61: the leader takes the held call.
        assert!(!set);
        assert!(took > Duration::from_secs(1) && took < HOLD, "{took:?}");
        let leader = c.wait_leader(&[s, f]).await?;
        assert!(has(&c, leader, "h"));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-004, ARC-7
#[test]
fn a_call_that_the_dead_leader_refuses_waits_for_the_next_one() {
    // ruling: M8-Q28
    let mut sim = sim(180);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        // Its host stays up and refuses, as that of a process that ended.
        c.server(leader).unwrap().shutdown().await;
        // Its followers still take it for the leader, and nothing listens there.
        assert!(current_leader(&c, f).is_some());
        let (set, one) = (kvs("set", "r", ""), get("a", |_| {}));
        let wait = blocked(&c, f, Duration::from_secs(1));
        let write = async |after| {
            tokio::time::sleep(Duration::from_millis(after)).await;
            timed(f, "KVS.Apply", &set).await
        };
        let (w0, w1, w2, read, blocking) = tokio::join!(
            write(0),
            write(100),
            write(200),
            timed(f, "KVS.Get", &one),
            timed(f, "KVS.Get", &wait),
        );
        let mut held = 0;
        for (answer, took) in [w0, w1, w2] {
            match answer {
                Ok(set) => assert!(!de::<bool>(&set)),
                // One that dials the old leader when the next one comes, for all it knows was sent.
                Err(CallError::Remote(e)) if e.ends_with("the leader changed during the call") => {
                    continue;
                }
                Err(e) => panic!("{e:?}"),
            }
            assert!(took > Duration::from_millis(500) && took < HOLD, "{took:?}");
            held += 1;
        }
        // They dial every 250 ms, each at another moment.
        assert!(held >= 2, "{held}");
        let read: IndexedDirEntries = de(&read.0?);
        assert!(read.known_leader);
        blocking.0?;
        // With the last one too there is no leader until the hold ends.
        let new = c.wait_leader(&but(&c, leader)).await?;
        assert!(has(&c, new, "r"));
        let last = but(&c, leader).into_iter().find(|i| *i != new).unwrap();
        c.server(new).unwrap().shutdown().await;
        let (write, took) = timed(last, "KVS.Apply", &kvs("set", "s", "")).await;
        assert!(
            matches!(&write, Err(CallError::Remote(e)) if e == NO_LEADER),
            "{write:?}"
        );
        at(took, HOLD, Duration::ZERO);
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-004, ARC-7
#[test]
fn stale_read_without_raft_state_is_held() {
    let mut sim = sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        rpc(&addr(1), "Status.Leader", &EMPTY_MAP).await?;
        // rpc.md §9.3 run A6; ruling: M4c-Q73.
        let (reply, took) = timed(1, "KVS.Get", &get("a", stale)).await;
        assert!(matches!(reply, Err(CallError::Remote(e)) if e == NO_LEADER));
        at(took, HOLD, Duration::ZERO);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn consistent_read_on_an_isolated_leader_is_not_answered_from_its_state() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        isolate(leader, &but(&c, leader));
        // ruling: M4c-Q59, Q72.
        let (reply, took) = timed(leader, "KVS.Get", &get("a", consistent)).await;
        assert!(
            matches!(&reply, Err(CallError::Remote(e)) if e == NO_LEADER),
            "{reply:?}"
        );
        at(took, HOLD, Duration::ZERO);
        let state = c.server(leader).unwrap().metrics().borrow().state;
        assert_eq!(state, ServerState::Leader);
        Ok(())
    });
    sim.run().unwrap();
}

/// The `KVS.Get` of `a`, blocked on the current index of host `i` for `wait`.
fn blocked(c: &Cluster, i: usize, wait: Duration) -> Vec<u8> {
    let index = c.server(i).unwrap().reader().snapshot().kv_get("a").1;
    get("a", |r| {
        r.min_query_index = index;
        r.max_query_time = nanos(wait);
    })
}

/// Opens `f`'s two forwarding sessions: turmoil refuses a new dial to a partitioned host at
/// once, so a silent leader needs sessions that are already open.
async fn warm(c: &Cluster, f: usize) -> Result {
    rpc(&addr(f), "KVS.Apply", &kvs("set", "warm", "")).await?;
    let index = c.server(f).unwrap().reader().snapshot().kv_get("a").1;
    // Behind the current index: forwarded on the blocking session, answered at once.
    let behind = get("a", |r| r.min_query_index = index - 1);
    rpc(&addr(f), "KVS.Get", &behind).await?;
    Ok(())
}

// req: WIRE-004
#[test]
fn consistent_read_is_answered_on_the_leader_and_through_a_follower() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        for i in [leader, f] {
            // ruling: M4c-Q59; rpc.md §9.16 g: true and 0 on the leader and forwarded.
            let (reply, took) = timed(i, "KVS.Get", &get("a", consistent)).await;
            let reply: IndexedDirEntries = de(&reply?);
            assert!(took <= AT_ONCE, "s{i}: {took:?}");
            assert_eq!(reply.entries.unwrap()[0].key, "a");
            assert!(reply.known_leader);
            assert_eq!(reply.last_contact, 0);
            assert_eq!(reply.consistency_level, "");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn held_consistent_read_is_checked_again_after_a_quorum_ack() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        isolate(leader, &but(&c, leader));
        let start = Instant::now();
        let read =
            tokio::spawn(async move { timed(leader, "KVS.Get", &get("a", consistent)).await });
        // Healed before any follower's election timeout: the same leader acks again.
        tokio::time::sleep(Duration::from_millis(500)).await;
        support::heal(leader, &but(&c, leader));
        let (reply, _) = read.await?;
        let reply: IndexedDirEntries = de(&reply?);
        // ruling: M4c-Q72: tried again on the new quorum ack, not at the deadline.
        let took = start.elapsed();
        assert!(
            took >= Duration::from_millis(500) && took < HOLD,
            "{took:?}"
        );
        assert_eq!(reply.entries.unwrap()[0].key, "a");
        assert_eq!(c.leader(&c.all()), Some(leader));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn held_consistent_read_is_routed_to_a_new_leader() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (old, _) = up(&c).await?;
        rpc(&addr(old), "KVS.Apply", &kvs("set", "a", "")).await?;
        let rest = but(&c, old);
        isolate(old, &rest);
        let start = Instant::now();
        let read = tokio::spawn(async move { timed(old, "KVS.Get", &get("a", consistent)).await });
        let new = c.wait_leader(&rest).await?;
        assert_ne!(new, old);
        support::heal(old, &rest);
        let (reply, _) = read.await?;
        let reply: IndexedDirEntries = de(&reply?);
        // ruling: M4c-Q72: the held call goes to the leader that became known.
        assert!(start.elapsed() < HOLD, "{:?}", start.elapsed());
        assert_eq!(reply.entries.unwrap()[0].key, "a");
        assert_eq!(sessions_from(&c, new, old), 1, "{:?}", c.accepted(new));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn forwarded_calls_to_a_silent_leader_end_at_their_deadline() {
    let mut sim = sim(120);
    // Elections take 5 to 10 s, so the followers keep the silent leader past both deadlines.
    let opts = Opts {
        performance: "raft_multiplier = 5\nrpc_hold_timeout = \"1s\"".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let read = blocked(&c, f, Duration::from_secs(1));
        warm(&c, f).await?;
        // turmoil drops the packets on the open sessions: no reset reaches the follower.
        isolate(leader, &but(&c, leader));
        let start = Instant::now();
        let write = tokio::spawn(async move { timed(f, "KVS.Apply", &kvs("set", "w", "")).await });
        let (read, read_took) = timed(f, "KVS.Get", &read).await;
        let (write, write_took) = write.await?;
        // ruling: M4c-Q82: a write ends at the hold plus propose_timeout (1 s each), a
        // blocking read at its wait plus all its jitter plus the hold; ruling: M4c-Q60: the
        // pool's text after the one prefix.
        let timed_out = format!("{PREFIX}RPC call timed out");
        assert!(
            matches!(&write, Err(CallError::Remote(e)) if *e == timed_out),
            "{write:?}"
        );
        at(write_took, Duration::from_secs(2), Duration::ZERO);
        assert!(
            matches!(&read, Err(CallError::Remote(e)) if *e == timed_out),
            "{read:?}"
        );
        at(
            read_took,
            Duration::from_millis(2_062),
            Duration::from_millis(1),
        );
        assert!(start.elapsed() < Duration::from_secs(5));
        // No election yet: the deadlines ended the calls, not a leader change.
        for i in but(&c, leader) {
            assert_eq!(c.server(i).unwrap().leader_addr(), Some(addr(leader)));
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn in_flight_calls_end_when_the_leader_changes() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let read = blocked(&c, f, Duration::from_secs(4));
        warm(&c, f).await?;
        isolate(leader, &but(&c, leader));
        let write = tokio::spawn(async move { timed(f, "KVS.Apply", &kvs("cas", "w", "")).await });
        let (read, read_took) = timed(f, "KVS.Get", &read).await;
        let (write, write_took) = write.await?;
        let new = c.wait_leader(&but(&c, leader)).await?;
        assert_ne!(new, leader);
        // ruling: M4c-Q82: the write fails fast and is not sent again (it may have applied).
        assert!(
            matches!(&write, Err(CallError::Remote(e)) if *e == format!("{PREFIX}the leader changed during the call")),
            "{write:?}"
        );
        assert!(write_took < 2 * ELECTION_MAX + 10 * TICK, "{write_took:?}");
        // The read is routed again and blocks for the rest of its wait at the new leader (ruling
        // M5-Q41).
        let read: IndexedDirEntries = de(&read?);
        assert!(read.known_leader);
        at(read_took, Duration::from_secs(4), Duration::from_millis(250));
        Ok(())
    });
    sim.run().unwrap();
}

/// The most forwarded blocking reads of one client IP (ruling M4c-Q85).
const PER_IP: usize = 512;

/// The refusal of the next forwarded blocking read from that IP (ruling M4c-Q81, Q85; unsu
/// text).
const CAPPED: &str = "more than 512 blocking queries forwarded for this address";

/// A call in flight from a test host.
type Call = tokio::task::JoinHandle<std::result::Result<Vec<u8>, CallError>>;

/// Sends `n` copies of `read` to `f` from this host, over as many client sessions of its own
/// as their 256 streams need, so all are in flight at once.
fn spread(f: usize, read: &[u8], n: usize) -> Vec<Call> {
    calls(f, "KVS.Get", read, n)
}

/// Sends `n` copies of `method` with `body` to host `i` from this host, as [`spread`] does.
fn calls(i: usize, method: &'static str, body: &[u8], n: usize) -> Vec<Call> {
    let pools: Vec<_> = (0..n.div_ceil(256))
        .map(|_| std::sync::Arc::new(own_pool()))
        .collect();
    (0..n)
        .map(|k| {
            let (pool, body) = (
                std::sync::Arc::clone(&pools[k % pools.len()]),
                body.to_vec(),
            );
            tokio::spawn(async move { pool.call(&addr(i), method, &body).await })
        })
        .collect()
}

// req: WIRE-004
#[test]
fn forwarded_blocking_reads_per_ip_are_capped() {
    let mut sim = sim(180);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let read = blocked(&c, f, Duration::from_secs(30));
        let held = spread(f, &read, PER_IP);
        tokio::time::sleep(Duration::from_millis(500)).await;
        // ruling: M4c-Q81, Q85: refused at once, not queued.
        let (refused, took) = timed(f, "KVS.Get", &read).await;
        assert!(
            matches!(&refused, Err(CallError::Remote(e)) if e == CAPPED),
            "{refused:?}"
        );
        assert!(took <= AT_ONCE, "{took:?}");
        // Other calls are not capped: a default read, a write and a local stale blocking read.
        rpc(&addr(f), "KVS.Get", &get("a", |_| {})).await?;
        rpc(&addr(f), "KVS.Apply", &kvs("set", "b", "")).await?;
        for h in held {
            h.await??;
        }
        // The slots are free again.
        rpc(&addr(f), "KVS.Get", &blocked(&c, f, Duration::from_secs(1))).await?;
        Ok(())
    });
    sim.run().unwrap();
}

/// A client pool of a test host's own: the thread-local one of `support::rpc` serves only one
/// client host.
fn own_pool() -> Pool<TurmoilNet> {
    let mut cfg = PoolConfig::new(Preamble {
        tls: None,
        byte: 0x04,
    });
    cfg.call_timeout = Duration::from_secs(700);
    cfg.header_options = kiyome_codec::Options::consul();
    Pool::new(TurmoilNet, cfg)
}

/// Sends [`PER_IP`] copies of `read` to `f` from clients of their own, waits `settle`, then
/// drops the clients with whatever is still in flight. Returns how many were answered
/// `CAPPED`.
async fn abandon(f: usize, read: &[u8], settle: Duration) -> usize {
    let held = spread(f, read, PER_IP);
    tokio::time::sleep(settle).await;
    let mut capped = 0;
    for h in held {
        if h.is_finished() {
            let r = h.await.unwrap();
            assert!(
                matches!(&r, Err(CallError::Remote(e)) if e == CAPPED),
                "{r:?}"
            );
            capped += 1;
        } else {
            h.abort();
        }
    }
    capped
}

// req: WIRE-004
#[test]
fn abandoned_forwarded_read_releases_its_stream() {
    let mut sim = sim(180);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let (follower, leading) = (c.server(f).unwrap(), c.server(leader).unwrap());
        let read = blocked(&c, f, Duration::from_secs(60));
        assert_eq!(abandon(f, &read, Duration::from_millis(200)).await, 0);
        // ruling: M4c-Q89: the pool resets the dropped calls' streams, so the follower aborts
        // the reads, which frees their slots, and the leader drops its calls.
        let start = Instant::now();
        wait_until("the reads to end on both", || {
            follower.detached_reads() == 0 && leading.blocking_reads() == 0
        })
        .await?;
        assert!(start.elapsed() <= 10 * TICK, "{:?}", start.elapsed());
        let (reply, took) = timed(f, "KVS.Get", &blocked(&c, f, Duration::from_secs(1))).await;
        reply?;
        assert!(took >= Duration::from_secs(1), "{took:?}");
        Ok(())
    });
    sim.run().unwrap();
}

/// The follower and a 1 s blocking read, handed from the test client to the other one.
type Handoff = std::sync::Arc<std::sync::Mutex<Option<(usize, Vec<u8>)>>>;

// req: WIRE-004
#[test]
fn abandoned_reads_do_not_pile_up_across_cycles() {
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let shared = Handoff::default();
    let to_other = std::sync::Arc::clone(&shared);
    sim.client("other", async move {
        // Another client IP, reading through the same follower all along.
        wait_until("the cluster", || to_other.lock().unwrap().is_some()).await?;
        let (f, read) = to_other.lock().unwrap().clone().unwrap();
        let pool = own_pool();
        for _ in 0..5 {
            let start = Instant::now();
            pool.call(&addr(f), "KVS.Get", &read).await?;
            assert!(start.elapsed() >= Duration::from_secs(1));
        }
        Ok(())
    });
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        *shared.lock().unwrap() = Some((f, blocked(&c, f, Duration::from_secs(1))));
        let (follower, leading) = (c.server(f).unwrap(), c.server(leader).unwrap());
        let read = blocked(&c, f, Duration::from_secs(60));
        // ruling: M4c-Q89: each cycle's reads end with their client, on the follower and on the
        // leader, within 10 ticks, so reads do not pile up across cycles: each cycle is served
        // in full (none capped, M4c-Q85), and only the other client's read is left after it.
        for cycle in 1..=18 {
            assert_eq!(
                abandon(f, &read, Duration::from_millis(200)).await,
                0,
                "cycle {cycle}"
            );
            let start = Instant::now();
            wait_until("the cycle's reads to end", || {
                follower.detached_reads() <= 1 && leading.blocking_reads() <= 1
            })
            .await?;
            assert!(
                start.elapsed() <= 10 * TICK,
                "cycle {cycle}: {:?}",
                start.elapsed()
            );
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn silent_session_is_dropped_after_a_timeout() {
    let mut sim = sim(120);
    // Elections take 5 to 10 s, so the follower keeps the silent leader.
    let opts = Opts {
        performance: "raft_multiplier = 5\nrpc_hold_timeout = \"1s\"".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 3, &opts);
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        warm(&c, f).await?;
        assert_eq!(sessions_from(&c, leader, f), 2);
        // The link stays open; the leader's side sends nothing until it is released.
        turmoil::hold(support::host(leader), support::host(f));
        let (write, took) = timed(f, "KVS.Apply", &kvs("set", "w", "")).await;
        let timed_out = format!("{PREFIX}RPC call timed out");
        assert!(
            matches!(&write, Err(CallError::Remote(e)) if *e == timed_out),
            "{write:?}"
        );
        at(took, Duration::from_secs(2), Duration::ZERO);
        turmoil::release(support::host(leader), support::host(f));
        // ruling: M4c-Q82: the next call dials a new session instead of the silent one.
        rpc(&addr(f), "KVS.Apply", &kvs("set", "w2", "")).await?;
        assert_eq!(sessions_from(&c, leader, f), 3, "{:?}", c.accepted(leader));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn proposed_write_is_not_routed_again() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (old, _) = up(&c).await?;
        let rest = but(&c, old);
        isolate(old, &rest);
        let start = Instant::now();
        let write = tokio::spawn(async move { rpc(&addr(old), "KVS.Apply", &kvs("set", "p", "")).await });
        let new = c.wait_leader(&rest).await?;
        support::heal(old, &rest);
        // ruling: M4c-Q83: the new leader's log truncates the old leader's entry; the write
        // was proposed, so it is answered and never sent to the new leader.
        let write = write.await?;
        assert!(
            matches!(&write, Err(CallError::Remote(e)) if *e == format!("{PREFIX}the leader changed during the call")),
            "{write:?}"
        );
        assert!(start.elapsed() < HOLD, "{:?}", start.elapsed());
        let data = c.converged(&c.all()).await?;
        assert!(data.kv_get("p").0.is_none());
        assert_eq!(sessions_from(&c, new, old), 0);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn held_stale_read_is_served_once_synced() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        assert!(
            c.server(1)
                .unwrap()
                .metrics()
                .borrow()
                .last_applied
                .is_none()
        );
        // ruling: M4c-Q73: held until a leader is known and its term applied here.
        let (reply, took) = timed(1, "KVS.Get", &get("a", stale)).await;
        let reply: IndexedDirEntries = de(&reply?);
        // Answered at once, it would take one round trip of 2 ticks.
        assert!(took > 3 * TICK && took < HOLD, "{took:?}");
        assert!(reply.known_leader);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn isolated_leader_answers_no_cluster_leader_for_a_write() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        isolate(leader, &but(&c, leader));
        // The proposal ends with the hold (rpc.md §9.3).
        let (reply, took) = timed(leader, "KVS.Apply", &kvs("set", "x", "")).await;
        assert!(
            matches!(&reply, Err(CallError::Remote(e)) if e == NO_LEADER),
            "{reply:?}"
        );
        at(took, HOLD, Duration::ZERO);
        Ok(())
    });
    sim.run().unwrap();
}

/// Two heartbeat ticks of openraft (3/2 of the heartbeat each), after which its metrics have shown
/// what a change of the links does.
const SEEN: Duration = Duration::from_millis(300);

/// Asserts that host `i` takes neither a default read of `a` nor a write, and names no leader.
async fn assert_no_leader(i: usize) -> Result {
    let start = Instant::now();
    let write = tokio::spawn(async move { refused(i, "KVS.Apply", &kvs("set", "x", "")).await });
    assert_eq!(refused(i, "KVS.Get", &get("a", |_| {})).await, NO_LEADER);
    assert_eq!(write.await?, NO_LEADER);
    at(start.elapsed(), HOLD, Duration::ZERO);
    let named: String = de(&rpc(&addr(i), "Status.Leader", &EMPTY_MAP).await?);
    assert_eq!(named, "");
    Ok(())
}

async fn stale_get(i: usize) -> Result<IndexedDirEntries> {
    Ok(de(&rpc(&addr(i), "KVS.Get", &get("a", stale)).await?))
}

// req: WIRE-004, ARC-7
#[test]
fn a_leader_without_its_quorum_answers_no_default_read() {
    // ruling: M5-Q38.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        let rest = but(&c, leader);
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        isolate(leader, &rest);
        // Nobody else can lead yet.
        tokio::time::sleep(5 * SEEN).await;
        let (reply, took) = timed(leader, "KVS.Get", &get("a", |_| {})).await;
        assert!(took <= AT_ONCE, "{took:?}");
        let reply: IndexedDirEntries = de(&reply?);
        assert_eq!((reply.known_leader, reply.last_contact), (true, 0));

        // Past the lease of 2 s.
        tokio::time::sleep(3 * SEEN).await;
        assert_no_leader(leader).await?;
        let m = c.server(leader).unwrap().metrics().borrow().clone();
        assert_eq!(m.state, ServerState::Leader);
        let first = stale_get(leader).await?;
        assert_eq!(first.entries.unwrap()[0].key, "a");
        assert!(!first.known_leader);
        // Since the last answer before the cut.
        let (cut, about) = (nanos(8 * SEEN + HOLD), nanos(SEEN));
        assert!(
            (cut - about..=cut + about).contains(&first.last_contact),
            "{}",
            first.last_contact
        );
        // rpc.md §9.19: `0` is a leader's.
        let stats: RaftStats = de(&rpc(&addr(leader), "Status.RaftStats", &EMPTY_MAP).await?);
        assert!(stats.last_contact.starts_with("9."), "{stats:?}");
        let wait = Duration::from_secs(5);
        tokio::time::sleep(wait).await;
        let grew = stale_get(leader).await?.last_contact - first.last_contact;
        assert!(
            (nanos(wait) - about..=nanos(wait) + about).contains(&grew),
            "{grew}"
        );

        let new = c.wait_leader(&rest).await?;
        rpc(&addr(new), "KVS.Apply", &kvs("set", "b", "")).await?;
        heal(leader, &rest);
        let reply: IndexedDirEntries = de(&rpc(&addr(leader), "KVS.Get", &get("b", |_| {})).await?);
        assert_eq!(reply.entries.unwrap()[0].key, "b");
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn a_leader_without_its_quorum_refuses_a_forwarded_read_and_a_save() {
    // ruling: M5-Q38.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 5, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        let rest: Vec<_> = but(&c, leader).into_iter().filter(|i| *i != f).collect();
        isolate(leader, &rest);
        isolate(f, &rest);
        tokio::time::sleep(ELECTION_MAX + SEEN).await;
        // The follower still follows it.
        assert_eq!(c.server(f).unwrap().leader_addr(), Some(addr(leader)));
        let (reply, took) = timed(f, "KVS.Get", &get("a", |_| {})).await;
        let Err(CallError::Remote(e)) = reply else {
            panic!("{reply:?}");
        };
        assert_eq!(e, format!("{PREFIX}{NO_LEADER}"));
        at(took, HOLD, Duration::ZERO);
        // rpc.md §9.11: no hold.
        for i in [leader, f] {
            let save = snapshot_header(0, false, "");
            let (reply, archive) = snapshot_call(&addr(i), &save, None, true).await?;
            assert_eq!((reply.error.as_str(), archive.len()), (NO_LEADER, 0), "{i}");
        }
        // http-api.md §9.26: a stale one is of its own state, and names no leader.
        let save = snapshot_header(0, true, "");
        let (reply, archive) = snapshot_call(&addr(leader), &save, None, true).await?;
        assert_eq!((reply.error.as_str(), reply.known_leader), ("", false));
        kiyome_snapshot::read_archive(&archive[..])?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn a_blocked_read_on_a_leader_that_lost_its_quorum_is_refused() {
    // ruling: M5-Q41.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 5, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let wait = Duration::from_secs(4);
        let read = blocked(&c, leader, wait);
        let mut old: KeyRequest = de(&read);
        old.allow_stale = true;
        let old = enc(&old);
        warm(&c, f).await?;
        let of = |i: usize, read: &Vec<u8>| {
            let read = read.clone();
            tokio::spawn(async move { timed(i, "KVS.Get", &read).await })
        };
        let (here, through, stale) = (of(leader, &read), of(f, &read), of(leader, &old));
        tokio::time::sleep(TICK).await;
        // The follower still follows it.
        let rest: Vec<_> = but(&c, leader).into_iter().filter(|i| *i != f).collect();
        isolate(leader, &rest);
        isolate(f, &rest);
        let (reply, took) = stale.await?;
        assert!(!de::<IndexedDirEntries>(&reply?).known_leader);
        at(took, wait, wait / 16);
        for (read, text) in [
            (here, NO_LEADER.to_owned()),
            (through, format!("{PREFIX}{NO_LEADER}")),
        ] {
            let (reply, took) = read.await?;
            assert!(
                matches!(&reply, Err(CallError::Remote(e)) if *e == text),
                "{reply:?}"
            );
            at(took, wait + HOLD, wait / 16);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7, RFT-005
#[test]
fn a_transfer_fails_no_blocked_read_and_prolongs_none() {
    // ruling: M5-Q41. With five servers the pause of the heartbeats outlasts the lease by seconds.
    let mut sim = sim(120);
    let opts = Opts {
        performance: "raft_multiplier = 5".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 5, &opts);
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        for f in but(&c, leader) {
            warm(&c, f).await?;
        }
        let start = Instant::now();
        let transfer = tokio::spawn(async move {
            transfer_leader(leader).await.unwrap();
            start.elapsed()
        });
        // They end before, during and after the transfer.
        let mut reads = Vec::new();
        for (i, tenths) in c
            .all()
            .into_iter()
            .flat_map(|i| (1..=300).step_by(3).map(move |t| (i, t)))
        {
            let wait = Duration::from_millis(100 * tenths);
            let read = blocked(&c, leader, wait);
            reads.push((
                i,
                wait,
                tokio::spawn(async move { timed(i, "KVS.Get", &read).await }),
            ));
        }
        let moved = transfer.await?;
        assert!(
            moved > 5 * ELECTION_MAX && moved < Duration::from_secs(25),
            "{moved:?}"
        );
        for (i, wait, read) in reads {
            let (reply, took) = read.await?;
            let reply: IndexedDirEntries = de(&reply?);
            assert_eq!(reply.entries.unwrap()[0].key, "a", "{i} {wait:?}");
            // The leader's answer.
            assert_eq!(
                (reply.known_leader, reply.last_contact),
                (true, 0),
                "{i} {wait:?}"
            );
            at(took, wait, wait / 16 + 20 * AT_ONCE);
        }
        assert_ne!(c.leader(&c.all()), Some(leader));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn a_restarted_leader_waits_for_its_quorum() {
    // ruling: M5-Q38. openraft goes on as the leader, and has heard nobody since.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        let rest = but(&c, leader);
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        c.crash(leader);
        wait_until("the crash", || c.server(leader).is_none()).await?;
        isolate(leader, &rest);
        c.restart(leader);
        wait_until("the restart", || c.server(leader).is_some()).await?;
        wait_until("its old term", || {
            let m = c.server(leader).unwrap().metrics().borrow().clone();
            let applied = m.last_applied.map(|id| id.leader_id.term);
            m.state == ServerState::Leader && applied == Some(m.current_term)
        })
        .await?;
        let m = c.server(leader).unwrap().metrics().borrow().clone();
        assert_eq!(m.millis_since_quorum_ack, None);
        assert_no_leader(leader).await?;
        let reply = stale_get(leader).await?;
        assert_eq!((reply.known_leader, reply.last_contact), (false, 0));
        heal(leader, &rest);
        rpc(&addr(leader), "KVS.Get", &get("a", |_| {})).await?;
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-004, ARC-7
#[test]
fn a_slow_quorum_is_waited_for() {
    // ruling: M5-Q38.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        let rest = but(&c, leader);
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        // After the lease, before the election timeout of a follower that starts at its end.
        isolate(leader, &rest);
        tokio::time::sleep(ELECTION_MAX + SEEN).await;
        assert_eq!(c.server(leader).unwrap().leader_addr(), None);
        let read = tokio::spawn(async move { timed(leader, "KVS.Get", &get("a", |_| {})).await });
        tokio::time::sleep(SEEN).await;
        assert!(!read.is_finished());
        heal(leader, &rest);
        let (reply, took) = read.await?;
        let reply: IndexedDirEntries = de(&reply?);
        assert_eq!((reply.known_leader, reply.last_contact), (true, 0));
        assert!(took >= SEEN && took <= 3 * SEEN, "{took:?}");
        assert_eq!(c.leader(&c.all()), Some(leader));
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, WIRE-004
#[test]
fn a_transfer_does_not_hold_default_reads() {
    // ruling: M5-Q38. With five servers at this multiplier the pause of the heartbeats outlasts the lease by seconds.
    let mut sim = sim(120);
    let opts = Opts {
        performance: "raft_multiplier = 5".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 5, &opts);
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        let start = Instant::now();
        let transfer = tokio::spawn(async move { transfer_leader(leader).await.unwrap() });
        // Until a second after it.
        let done = AtomicBool::new(false);
        let after = async {
            transfer.await?;
            let took = start.elapsed();
            tokio::time::sleep(Duration::from_secs(1)).await;
            done.store(true, Ordering::SeqCst);
            Result::Ok(took)
        };
        let done = || done.load(Ordering::SeqCst);
        let (took, here, through) = tokio::try_join!(
            after,
            longest_default_read(leader, done),
            longest_default_read(f, done)
        )?;
        assert!(took > 5 * ELECTION_MAX, "{took:?}");
        assert!(
            here <= 20 * AT_ONCE && through <= 20 * AT_ONCE,
            "{here:?} {through:?}"
        );
        assert_ne!(c.leader(&c.all()), Some(leader));
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, WIRE-004
#[test]
fn a_leader_cut_off_during_a_transfer_leads_until_its_end() {
    // ruling: M5-Q38.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 5, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        let s = c.server(leader).unwrap();
        let transfer = tokio::spawn(async move { transfer_leader(leader).await.is_ok() });
        wait_until("the pause", || s.transferring()).await?;
        let start = Instant::now();
        isolate(leader, &but(&c, leader));
        tokio::time::sleep(ELECTION_MAX + SEEN).await;
        assert_eq!(s.leader_addr(), Some(addr(leader)));
        wait_until("the end of the pause", || !s.transferring()).await?;
        // ruling: M8-Q20: the lease, and 5 s for the target.
        at(
            start.elapsed(),
            ELECTION_MAX + Duration::from_secs(5),
            HEARTBEAT,
        );
        assert!(!transfer.await?);
        assert_no_leader(leader).await?;
        assert!(!stale_get(leader).await?.known_leader);
        Ok(())
    });
    sim.run().unwrap();
}

// req: RFT-005, WIRE-004
#[test]
fn a_transfer_that_ends_early_leaves_the_leader_its_reads() {
    // ruling: M5-Q38; heartbeats are paused meanwhile (M4c-Q139).
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 5, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        let s = c.server(leader).unwrap();
        let transfer = tokio::spawn(async move { transfer_leader(leader).await.is_ok() });
        wait_until("the pause", || s.transferring()).await?;
        let ack = || s.metrics().borrow().millis_since_quorum_ack;
        let lease = u64::try_from(ELECTION_MAX.as_millis())?;
        wait_until("the end of the lease", || ack() > Some(lease)).await?;
        transfer.abort();
        let (reply, took) = timed(leader, "KVS.Get", &get("a", |_| {})).await;
        assert!(took <= SEEN, "{took:?}");
        assert!(de::<IndexedDirEntries>(&reply?).known_leader);
        assert_eq!(c.leader(&c.all()), Some(leader));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn a_single_server_leads_when_idle() {
    // ruling: M5-Q38: a single voter is its own quorum.
    let hour = Duration::from_secs(3_600);
    let step = Duration::from_millis(50);
    // Coarse ticks, for the long time.
    let mut sim = turmoil::Builder::new()
        .simulation_duration(hour + Duration::from_secs(60))
        .tick_duration(step)
        .build();
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        rpc(&addr(1), "KVS.Apply", &kvs("set", "a", "")).await?;
        tokio::time::sleep(hour).await;
        assert_eq!(c.server(1).unwrap().leader_addr(), Some(addr(1)));
        let (reply, took) = timed(1, "KVS.Get", &get("a", |_| {})).await;
        assert!(took <= 10 * step, "{took:?}");
        let reply: IndexedDirEntries = de(&reply?);
        assert_eq!((reply.known_leader, reply.last_contact), (true, 0));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn forwarded_blocking_read_body_over_64k_is_refused() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        let read = |key_len: usize| {
            get(&"k".repeat(key_len), |r| {
                r.min_query_index = 1 << 40;
                r.max_query_time = nanos(Duration::from_secs(1));
            })
        };
        // ruling: M4c-Q84: refused at once, before anything runs detached.
        let big = read(64 << 10);
        assert!(big.len() > 64 << 10);
        let (refused, took) = timed(f, "KVS.Get", &big).await;
        let text = "a forwarded blocking query body is limited to 65536 bytes";
        assert!(
            matches!(&refused, Err(CallError::Remote(e)) if e == text),
            "{refused:?}"
        );
        assert!(took <= AT_ONCE, "{took:?}");
        assert_eq!(c.server(f).unwrap().detached_reads(), 0);
        // A body within the limit is forwarded; a non-blocking one has no such limit.
        let small = read((64 << 10) - 1024);
        assert!(small.len() <= 64 << 10);
        rpc(&addr(f), "KVS.Get", &small).await?;
        rpc(&addr(f), "KVS.Get", &get(&"k".repeat(64 << 10), |_| {})).await?;
        Ok(())
    });
    sim.run().unwrap();
}

/// Starts `hosts` client hosts that each send [`PER_IP`] copies of the read handed over in
/// `shared` to its follower, all at once, and expect every one answered.
fn readers(sim: &mut turmoil::Sim<'static>, hosts: usize, shared: &Handoff) {
    for h in 1..=hosts {
        let shared = std::sync::Arc::clone(shared);
        sim.client(format!("c{h}"), async move {
            wait_until("the cluster", || shared.lock().unwrap().is_some()).await?;
            let (f, read) = shared.lock().unwrap().clone().unwrap();
            for r in spread(f, &read, PER_IP) {
                r.await??;
            }
            Ok(())
        });
    }
}

// req: WIRE-004
#[test]
fn detached_blocking_reads_are_capped_per_server() {
    let mut sim = sim(240);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let shared = Handoff::default();
    // Eight more client IPs, 512 reads each: each under its own cap.
    readers(&mut sim, 8, &shared);
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let read = blocked(&c, f, Duration::from_secs(20));
        *shared.lock().unwrap() = Some((f, read.clone()));
        let s = c.server(f).unwrap();
        wait_until("4096 detached reads", || s.detached_reads() == 4096).await?;
        // ruling: M4c-Q85: 16 sessions of 256 streams carry them.
        assert_eq!(sessions_from(&c, leader, f), 16);
        // ruling: M4c-Q85: another IP, under its own cap, is refused at once.
        let (refused, took) = timed(f, "KVS.Get", &read).await;
        // unsu text (ruling M4c-Q85)
        let text = "more than 4096 blocking queries forwarded by this server";
        assert!(
            matches!(&refused, Err(CallError::Remote(e)) if e == text),
            "{refused:?}"
        );
        assert!(took <= AT_ONCE, "{took:?}");
        // Other calls still pass.
        rpc(&addr(f), "KVS.Get", &get("a", |_| {})).await?;
        wait_until("the reads to end", || s.detached_reads() == 0).await?;
        rpc(&addr(f), "KVS.Get", &blocked(&c, f, Duration::from_secs(1))).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn detached_blocking_read_bodies_are_capped_in_bytes() {
    let mut sim = sim(180);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let shared = Handoff::default();
    // Two more client IPs, 512 reads of 64 KiB each: 64 MiB in all.
    readers(&mut sim, 2, &shared);
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        let read = |key_len: usize| {
            get(&"k".repeat(key_len), |r| {
                r.min_query_index = 1 << 40;
                r.max_query_time = nanos(Duration::from_secs(20));
            })
        };
        // A body of exactly 64 KiB, the largest one forwarded (ruling M4c-Q84).
        let key_len = 64_000 + (64 << 10) - read(64_000).len();
        let full = read(key_len);
        assert_eq!(full.len(), 64 << 10);
        *shared.lock().unwrap() = Some((f, full.clone()));
        let s = c.server(f).unwrap();
        wait_until("1024 detached reads", || s.detached_reads() == 1024).await?;
        // ruling: M4c-Q85: their bodies hold all 64 MiB, so any other is refused at once.
        // unsu text (ruling M4c-Q85)
        let text = "more than 67108864 bytes of blocking queries forwarded by this server";
        for body in [full, read(1)] {
            let (refused, took) = timed(f, "KVS.Get", &body).await;
            assert!(
                matches!(&refused, Err(CallError::Remote(e)) if e == text),
                "{refused:?}"
            );
            assert!(took <= AT_ONCE, "{took:?}");
        }
        wait_until("the reads to end", || s.detached_reads() == 0).await?;
        rpc(&addr(f), "KVS.Get", &read(1)).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn blocking_reads_beyond_one_session_are_all_served() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let shared = Handoff::default();
    // rpc.md §9.6: one agent keeps 150 to 201 blocking reads open; three IPs, 100 each.
    for host in ["c1", "c2"] {
        let shared = std::sync::Arc::clone(&shared);
        sim.client(host, async move {
            wait_until("the cluster", || shared.lock().unwrap().is_some()).await?;
            let (f, read) = shared.lock().unwrap().clone().unwrap();
            for r in spread(f, &read, 100) {
                r.await??;
            }
            Ok(())
        });
    }
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let read = blocked(&c, f, Duration::from_secs(2));
        *shared.lock().unwrap() = Some((f, read.clone()));
        let start = Instant::now();
        let mine = spread(f, &read, 100);
        let s = c.server(f).unwrap();
        wait_until("300 detached reads", || s.detached_reads() == 300).await?;
        // ruling: M4c-Q85: 300 calls overflow one session's 256 streams, so a second opens.
        assert_eq!(sessions_from(&c, leader, f), 2, "{:?}", c.accepted(leader));
        for r in mine {
            let reply: IndexedDirEntries = de(&r.await??);
            assert!(reply.known_leader);
        }
        // Each served after its full wait, none refused or queued behind another.
        at(
            start.elapsed(),
            Duration::from_secs(2),
            Duration::from_millis(125),
        );
        wait_until("the reads to end", || s.detached_reads() == 0).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn forwarded_blocking_reply_over_16_mib_fails() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (_, f) = up(&c).await?;
        // Five entries of 3.5 MiB: their list is a reply of over 16 MiB.
        for i in 0..5 {
            let value = vec![b'x'; 7 << 19];
            c.propose(&c.all(), kv_set(&format!("big/{i}"), value))
                .await?;
        }
        c.converged(&c.all()).await?;
        // Behind the index, so the leader answers at once, on a blocking session.
        let list = |key: &str| {
            enc(&KeyRequest {
                key: key.into(),
                min_query_index: 1,
                ..KeyRequest::default()
            })
        };
        // ruling: M4c-Q86: the blocking session takes replies of at most 16 MiB.
        let failed = match rpc(&addr(f), "KVS.List", &list("big/")).await {
            Err(CallError::Remote(e)) => e,
            Ok(reply) => format!("a reply of {} bytes", reply.len()),
            Err(e) => e.to_string(),
        };
        assert!(
            failed.starts_with(&format!("{PREFIX}RPC reply: ")),
            "{failed}"
        );
        // The next read is served.
        let one: IndexedDirEntries = de(&rpc(&addr(f), "KVS.List", &list("big/0")).await?);
        assert_eq!(one.entries.unwrap().len(), 1);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn detached_reads_stop_at_shutdown() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let read = blocked(&c, f, Duration::from_secs(60));
        let reads: Vec<_> = (0..3)
            .map(|_| {
                let read = read.clone();
                tokio::spawn(async move { rpc(&addr(f), "KVS.Get", &read).await })
            })
            .collect();
        let s = c.take(f).unwrap();
        wait_until("3 detached reads", || s.detached_reads() == 3).await?;
        let start = Instant::now();
        s.clone().shutdown().await;
        // No detached read outlives `shutdown`: back to the baseline at once, not after 60 s.
        wait_until("the baseline", || s.detached_reads() == 0).await?;
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "{:?}",
            start.elapsed()
        );
        for r in reads {
            // Answered `No cluster leader`, or cut with the session.
            assert!(r.await?.is_err());
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn client_reset_cancels_the_forwarded_read_on_the_leader() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        rpc(&addr(leader), "KVS.Apply", &kvs("set", "a", "")).await?;
        c.converged(&c.all()).await?;
        let (follower, leading) = (c.server(f).unwrap(), c.server(leader).unwrap());
        let mut raw = Raw::open(&addr(f)).await?;
        raw.send("KVS.Get", &blocked(&c, f, Duration::from_secs(30)))
            .await?;
        wait_until("the read on both", || {
            follower.detached_reads() == 1 && leading.blocking_reads() == 1
        })
        .await?;
        // ruling: M4c-Q89: the reset drops the follower's call, its detached read and the
        // stream to the leader, whose call is dropped in turn.
        raw.reset();
        let start = Instant::now();
        wait_until("the read to end on both", || {
            follower.detached_reads() == 0 && leading.blocking_reads() == 0
        })
        .await?;
        assert!(start.elapsed() <= 10 * TICK, "{:?}", start.elapsed());
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn blocking_replies_share_the_reply_budget() {
    let mut sim = sim(120);
    let c = Cluster::start(
        &mut sim,
        3,
        &Opts {
            blocking_reply_budget: Some(512 << 10),
            ..Opts::default()
        },
    );
    sim.client("test", async move {
        let (_, f) = up(&c).await?;
        c.propose(&c.all(), kv_set("big", vec![b'x'; 300 << 10]))
            .await?;
        c.propose(&c.all(), kv_set("small", vec![b'x'; 100 << 10]))
            .await?;
        c.converged(&c.all()).await?;
        // Behind the index, so the leader answers at once, on a blocking session.
        let read = |key: &str| get(key, |r| r.min_query_index = 1);
        // ruling: M4c-Q90: a reply needs up to about twice its size while it is read.
        let failed = refused(f, "KVS.Get", &read("big")).await;
        assert_eq!(
            failed,
            format!("{PREFIX}RPC reply: buffer budget exhausted")
        );
        // Six reads of 100 KiB: a charge leaked by each would exhaust the 512 KiB.
        for _ in 0..6 {
            let small: IndexedDirEntries = de(&rpc(&addr(f), "KVS.Get", &read("small")).await?);
            assert_eq!(small.entries.unwrap()[0].key, "small");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn forwarded_reply_keeps_its_budget_until_written() {
    // ruling: M4c-Q90: the reply needs about twice its size while it is read, so 2 MiB.
    const BUDGET: usize = 2 << 20;
    const VALUE: usize = 600 << 10;
    let mut sim = sim(120);
    let c = Cluster::start(
        &mut sim,
        3,
        &Opts {
            blocking_reply_budget: Some(BUDGET),
            ..Opts::default()
        },
    );
    sim.client("test", async move {
        let (_, f) = up(&c).await?;
        c.propose(&c.all(), kv_set("big", vec![b'x'; VALUE]))
            .await?;
        c.converged(&c.all()).await?;
        let follower = c.server(f).unwrap();
        // Behind the index, so the leader answers at once, on a blocking session; the client
        // does not read, so the reply stalls behind its yamux window.
        let mut raw = Raw::open(&addr(f)).await?;
        raw.send("KVS.Get", &get("big", |r| r.min_query_index = 1))
            .await?;
        // ruling: M4d-Q7: the forwarded reply keeps its reply-budget charge until written.
        wait_until("the reply to be charged", || {
            follower.blocking_reply_budget_free() <= BUDGET - VALUE
        })
        .await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(follower.blocking_reply_budget_free() <= BUDGET - VALUE);
        // ruling: M4d-Q40 (c): the server-wide detached-read permits go once it is served.
        assert_eq!(follower.detached_reads(), 0);
        let (_, error, body) = raw.reply().await?;
        assert_eq!(error, "");
        let got: IndexedDirEntries = de(&body);
        assert_eq!(
            got.entries.unwrap()[0].value.as_ref().unwrap().0.len(),
            VALUE
        );
        tokio::time::sleep(TICK).await;
        assert_eq!(follower.blocking_reply_budget_free(), BUDGET);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn stalled_replies_of_one_ip_are_capped_in_bytes() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let shared = Handoff::default();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (to_other, other_done) = (std::sync::Arc::clone(&shared), std::sync::Arc::clone(&done));
    sim.client("other", async move {
        // Another client IP, while the test client's replies stall.
        wait_until("the stalled replies", || to_other.lock().unwrap().is_some()).await?;
        let (f, read) = to_other.lock().unwrap().clone().unwrap();
        let got: IndexedDirEntries = de(&own_pool().call(&addr(f), "KVS.Get", &read).await?);
        assert_eq!(got.entries.unwrap()[0].key, "big/0");
        other_done.store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    });
    sim.client("test", async move {
        let (_, f) = up(&c).await?;
        // Four entries of 3 MiB: their list is a reply of about 12 MiB.
        for i in 0..4 {
            c.propose(&c.all(), kv_set(&format!("big/{i}"), vec![b'x'; 3 << 20]))
                .await?;
        }
        c.converged(&c.all()).await?;
        let follower = c.server(f).unwrap();
        // Behind the index, so the leader answers at once, on a blocking session.
        let list = get("big/", |r| r.min_query_index = 1);
        let mut first = Raw::open(&addr(f)).await?;
        let mut second = first.stream().await?;
        let mut third = first.stream().await?;
        // Two replies the client does not read: about 24 MiB of the IP's 32 MiB.
        first.send("KVS.List", &list).await?;
        second.send("KVS.List", &list).await?;
        // No read in flight (each detached read charges its IP before it ends, M4d-Q40) and
        // about 24 MiB still held: both replies are charged and stalled.
        wait_until("two stalled replies", || {
            follower.detached_reads() == 0
                && follower.blocking_reply_budget_free() <= (256 << 20) - (24 << 20)
        })
        .await?;
        // ruling: M4d-Q40 (b): a third would pass 32 MiB, so it is refused with the budget's
        // text.
        let (error, _) = third.call("KVS.List", &list).await?;
        assert_eq!(error, format!("{PREFIX}RPC reply: buffer budget exhausted"));
        // Another IP's forwarded blocking read is served meanwhile.
        *shared.lock().unwrap() = Some((f, get("big/0", |r| r.min_query_index = 1)));
        wait_until("the other IP's read", || {
            done.load(std::sync::atomic::Ordering::Relaxed)
        })
        .await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, WIRE-006, SEC-001
#[test]
fn follower_forwards_over_tls() {
    let pki = support::Pki::new();
    let hcl = pki.hcl("verify_incoming = true\n    verify_server_hostname = true");
    let client = pki.client("client.dc1.consul");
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
        let leader = c.wait_leader(&c.all()).await?;
        c.propose(&c.all(), register("n1")).await?;
        c.converged(&c.all()).await?;
        let f = c.all().into_iter().find(|i| *i != leader).unwrap();
        // rpc.md §1, §8.1: `0x03`, TLS, then the `0x04` session inside.
        let mut cfg = PoolConfig::new(Preamble {
            tls: Some(kiyome_rpc::ClientTls {
                byte: Some(0x03),
                config: client,
                server_name: "server.dc1.consul".try_into()?,
            }),
            byte: 0x04,
        });
        cfg.call_timeout = Duration::from_secs(60);
        cfg.header_options = kiyome_codec::Options::consul();
        let pool = Pool::new(TurmoilNet, cfg);
        let set: bool = de(&pool
            .call(&addr(f), "KVS.Apply", &kvs("set", "a", ""))
            .await?);
        assert!(!set);
        assert!(has(&c, leader, "a"));
        c.converged(&c.all()).await?;
        let index = c.server(f).unwrap().reader().snapshot().kv_get("a").1;
        let behind = get("a", |r| r.min_query_index = index - 1);
        let read: IndexedDirEntries = de(&pool.call(&addr(f), "KVS.Get", &behind).await?);
        assert_eq!(read.entries.unwrap().len(), 1);
        // rpc.md §8.1: every connection of the follower to the leader starts with `0x03`.
        let ip = turmoil_ip(f);
        let from: Vec<u8> = c
            .accepted(leader)
            .into_iter()
            .filter_map(|(p, b)| (p == ip).then_some(b))
            .collect();
        assert_ne!(from.len(), 0);
        assert!(from.iter().all(|b| *b == 0x03), "{from:?}");
        Ok(())
    });
    sim.run().unwrap();
}

/// Starts the cluster and cuts the leader off from its followers: it keeps leading (ruling
/// M4c-Q30), so a write served on it waits for a commit until its hold ends.
async fn cut_off(c: &Cluster) -> Result<usize> {
    let (leader, _) = up(c).await?;
    isolate(leader, &but(c, leader));
    Ok(leader)
}

/// Sends `n` sets of keys `{prefix}0..` to host `i` at once, from this host.
fn sets(i: usize, prefix: &str, n: usize) -> Vec<Call> {
    let pool = std::sync::Arc::new(own_pool());
    (0..n)
        .map(|k| {
            let (pool, body) = (
                std::sync::Arc::clone(&pool),
                kvs("set", &format!("{prefix}{k}"), ""),
            );
            tokio::spawn(async move { pool.call(&addr(i), "KVS.Apply", &body).await })
        })
        .collect()
}

/// Awaits `calls`, looking at `count` every tick meanwhile; the highest count seen.
async fn peak(calls: Vec<Call>, count: impl Fn() -> usize) -> Result<usize> {
    let mut most = 0;
    while !calls.iter().all(tokio::task::JoinHandle::is_finished) {
        most = most.max(count());
        tokio::time::sleep(TICK).await;
    }
    for call in calls {
        call.await??;
    }
    Ok(most)
}

// req: WIRE-004, ARC-6
#[test]
fn writes_beyond_the_slots_wait_and_all_apply() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, _) = up(&c).await?;
        let s = c.server(leader).unwrap();
        // ruling: M4c-Q110 (amended): 64 run at once from one IP, the rest wait, none refused.
        let most = peak(sets(leader, "w", 100), || s.client_writes()).await?;
        assert_eq!(most, 64);
        for k in 0..100 {
            assert!(has(&c, leader, &format!("w{k}")), "w{k}");
        }
        assert_eq!(s.detached_writes(), 0);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn follower_caps_writes_per_client_before_forwarding() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        let s = c.server(f).unwrap();
        // ruling: M4c-Q110 (amended): the follower holds its client's slot for each forward.
        let most = peak(sets(f, "w", 100), || s.client_writes()).await?;
        assert_eq!(most, 64);
        for k in 0..100 {
            assert!(has(&c, leader, &format!("w{k}")), "w{k}");
        }
        assert_eq!(s.client_writes(), 0);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn member_ip_is_not_held_to_the_client_cap() {
    let mut sim = sim(120);
    let c = Cluster::start(
        &mut sim,
        3,
        &Opts {
            ip_addrs: true,
            ..Opts::default()
        },
    );
    let shared = Handoff::default();
    // Two more client IPs, 64 writes each through the same follower.
    for h in 1..=2 {
        let shared = std::sync::Arc::clone(&shared);
        sim.client(format!("w{h}"), async move {
            wait_until("the cluster", || shared.lock().unwrap().is_some()).await?;
            let (f, _) = shared.lock().unwrap().clone().unwrap();
            for w in sets(f, &format!("c{h}/"), 64) {
                w.await??;
            }
            Ok(())
        });
    }
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        c.converged(&c.all()).await?;
        let f = but(&c, leader)[0];
        let s = c.server(leader).unwrap();
        // Warm: the follower's session to the leader is open.
        rpc(&addr(f), "KVS.Apply", &kvs("set", "warm", "")).await?;
        *shared.lock().unwrap() = Some((f, Vec::new()));
        let mine = sets(f, "t/", 64);
        // ruling: M4c-Q110 (amended), Q113: the follower's IP is a member's, so the leader holds
        // it to the member cap of 256, not the client cap of 64.
        let mut most = (0, 0);
        loop {
            let (detached, slots) = (s.detached_writes(), s.client_writes());
            most = (most.0.max(detached), most.1.max(slots));
            if has(&c, leader, "c1/63")
                && has(&c, leader, "c2/63")
                && mine.iter().all(tokio::task::JoinHandle::is_finished)
            {
                break;
            }
            tokio::time::sleep(TICK).await;
        }
        assert!(most.0 > 64 && most.0 <= 256, "{most:?}");
        assert_eq!(most.0, most.1);
        for w in mine {
            w.await??;
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn writes_beyond_the_server_cap_wait_and_all_apply() {
    // ruling: M4c-Q110 (amended): `WRITES_MAX`, 1024 writes served at once on a server.
    const CAP: usize = 1024;
    // 17 client IPs of 64 slots each: 1088 slots taken, 64 more writes than the cap.
    const HOSTS: usize = CAP / 64 + 1;
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let shared = Handoff::default();
    for h in 0..HOSTS {
        let shared = std::sync::Arc::clone(&shared);
        sim.client(format!("w{h}"), async move {
            wait_until("the cut", || shared.lock().unwrap().is_some()).await?;
            let (leader, _) = shared.lock().unwrap().clone().unwrap();
            for w in sets(leader, &format!("c{h}/"), 64) {
                w.await??;
            }
            Ok(())
        });
    }
    sim.client("test", async move {
        let leader = cut_off(&c).await?;
        let s = c.server(leader).unwrap();
        *shared.lock().unwrap() = Some((leader, Vec::new()));
        wait_until("every slot", || s.client_writes() == HOSTS * 64).await?;
        tokio::time::sleep(5 * TICK).await;
        assert_eq!(s.detached_writes(), CAP);
        // Before the hold ends: the writes commit, and the waiting ones take the freed permits.
        heal(leader, &but(&c, leader));
        wait_until("every write", || {
            (0..HOSTS).all(|h| has(&c, leader, &format!("c{h}/63")))
        })
        .await?;
        wait_until("the writes to end", || s.detached_writes() == 0).await?;
        for h in 0..HOSTS {
            for k in 0..64 {
                assert!(has(&c, leader, &format!("c{h}/{k}")), "c{h}/{k}");
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn queued_write_reset_before_its_slot_is_not_applied() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = cut_off(&c).await?;
        let s = c.server(leader).unwrap();
        let held = sets(leader, "w", 64);
        wait_until("64 writes", || s.detached_writes() == 64).await?;
        let mut raw = Raw::open(&addr(leader)).await?;
        raw.send("KVS.Apply", &kvs("set", "q", "")).await?;
        tokio::time::sleep(5 * TICK).await;
        // ruling: M4c-Q110 (amended): it waits for a slot, as an ordinary call.
        assert_eq!((s.detached_writes(), s.client_writes()), (64, 64));
        raw.reset();
        tokio::time::sleep(10 * TICK).await;
        // Before any election: the held writes commit and free their slots.
        heal(leader, &but(&c, leader));
        for w in held {
            w.await??;
        }
        wait_until("the writes to end", || s.detached_writes() == 0).await?;
        c.converged(&c.all()).await?;
        assert!(has(&c, leader, "w63"));
        assert!(!has(&c, leader, "q"));
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn detached_write_keeps_its_body_charge_until_it_ends() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = cut_off(&c).await?;
        let s = c.server(leader).unwrap();
        let set = enc(&KVSRequest {
            op: "set".into(),
            dir_ent: DirEntry {
                key: "big".into(),
                value: Some(Bytes(vec![b'x'; 1 << 20])),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        });
        let mut raw = Raw::open(&addr(leader)).await?;
        raw.send("KVS.Apply", &set).await?;
        wait_until("the write", || s.detached_writes() == 1).await?;
        raw.reset();
        tokio::time::sleep(10 * TICK).await;
        // ruling: M4c-Q110: the call is gone, but the write and its body's charge are not.
        assert_eq!(s.detached_writes(), 1);
        let free = s.listener_budget_free();
        assert!(free <= LISTENER_BUDGET - (1 << 20), "{free}");
        wait_until("the write to end", || s.detached_writes() == 0).await?;
        assert_eq!(s.listener_budget_free(), LISTENER_BUDGET);
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-7
#[test]
fn detached_writes_stop_at_shutdown() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = cut_off(&c).await?;
        let writes = calls(leader, "KVS.Apply", &kvs("set", "w", ""), 3);
        let s = c.take(leader).unwrap();
        wait_until("3 writes", || s.detached_writes() == 3).await?;
        let start = Instant::now();
        s.clone().shutdown().await;
        // ruling: M4c-Q110: `shutdown` stops them at once, not at the end of their hold.
        wait_until("the baseline", || s.detached_writes() == 0).await?;
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "{:?}",
            start.elapsed()
        );
        for w in writes {
            // Answered that the leader changed, or cut with the session.
            assert!(w.await?.is_err());
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn member_ip_is_capped_at_256_writes() {
    let mut sim = sim(120);
    let c = Cluster::start(
        &mut sim,
        5,
        &Opts {
            ip_addrs: true,
            ..Opts::default()
        },
    );
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        c.converged(&c.all()).await?;
        let f = but(&c, leader)[0];
        rpc(&addr(f), "KVS.Apply", &kvs("set", "warm", "")).await?;
        // The leader and one follower apart from the other three: no quorum, so writes wait
        // for a commit until their hold ends, and the follower keeps forwarding to the leader.
        let others: Vec<usize> = c
            .all()
            .into_iter()
            .filter(|i| ![leader, f].contains(i))
            .collect();
        isolate(leader, &others);
        isolate(f, &others);
        let s = c.server(leader).unwrap();
        // ruling: M4c-Q89, Q109: each cycle's client resets its calls; the writes they started
        // on the leader run on, holding the follower's member slots.
        for cycle in 1..=5 {
            let held = calls(f, "KVS.Apply", &kvs("set", "w", ""), 64);
            let want = (64 * cycle).min(256);
            wait_until("the cycle's writes", || s.detached_writes() == want).await?;
            tokio::time::sleep(20 * TICK).await;
            // ruling: M4c-Q113: never more than 256 for one member IP.
            assert_eq!(
                (s.detached_writes(), s.client_writes()),
                (want, want),
                "cycle {cycle}"
            );
            for h in held {
                h.abort();
            }
        }
        wait_until("the writes to end", || s.detached_writes() == 0).await?;
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn more_than_256_waiting_writes_per_ip_are_refused() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let leader = cut_off(&c).await?;
        let s = c.server(leader).unwrap();
        // 64 hold a slot, 256 wait for one.
        let held = calls(leader, "KVS.Apply", &kvs("set", "w", ""), 320);
        wait_until("64 writes", || s.detached_writes() == 64).await?;
        tokio::time::sleep(20 * TICK).await;
        // ruling: M4c-Q113: refused at once (unsu text).
        let (refused, took) = timed(leader, "KVS.Apply", &kvs("set", "w", "")).await;
        let text = "more than 256 writes waiting for this address";
        assert!(
            matches!(&refused, Err(CallError::Remote(e)) if e == text),
            "{refused:?}"
        );
        assert!(took <= AT_ONCE, "{took:?}");
        // Each ends with its hold.
        for h in held {
            assert!(h.await?.is_err());
        }
        assert_eq!(s.client_writes(), 0);
        Ok(())
    });
    sim.run().unwrap();
}

/// Holds the link of follower `f` to `leader`, sends 64 `KVS.Apply` `set`s (`w0`..`w63`) from
/// one client to `f`, waits until they hold its 64 slots, then sends a 65th (`x0`), which waits
/// for a slot.
async fn slots_taken(c: &Cluster, leader: usize, f: usize) -> Result<(Vec<Call>, Call)> {
    turmoil::hold(support::host(f), support::host(leader));
    let first = sets(f, "w", 64);
    let s = c.server(f).unwrap();
    wait_until("64 slots", || s.client_writes() == 64).await?;
    let mut last = sets(f, "x", 1);
    tokio::time::sleep(10 * TICK).await;
    assert_eq!(s.client_writes(), 64);
    Ok((first, last.pop().unwrap()))
}

// req: WIRE-004, ARC-6
#[test]
fn follower_write_rechecks_the_leader_after_its_slot_wait() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        let term = c.server(leader).unwrap().metrics().borrow().current_term;
        let start = Instant::now();
        let (first, last) = slots_taken(&c, leader, f).await?;
        // Below election_timeout_min, so no election starts.
        assert!(start.elapsed() < Duration::from_millis(500));
        turmoil::release(support::host(f), support::host(leader));
        for w in first {
            w.await??;
        }
        last.await??;
        // ruling M4c-Q113: the leader after the wait is the same, so the 65th goes to it.
        for k in 0..64 {
            assert!(has(&c, leader, &format!("w{k}")), "w{k}");
        }
        assert!(has(&c, leader, "x0"));
        assert_eq!(c.leader(&c.all()), Some(leader));
        assert_eq!(
            c.server(leader).unwrap().metrics().borrow().current_term,
            term
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, ARC-6
#[test]
fn leader_change_during_the_slot_wait_reroutes_the_write() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    let cc = c.clone();
    sim.client("test", async move {
        let (leader, f) = up(&c).await?;
        let (first, last) = slots_taken(&c, leader, f).await?;
        c.crash(leader);
        turmoil::release(support::host(f), support::host(leader));
        let rest = but(&c, leader);
        let mut failed = Vec::new();
        for (k, w) in first.into_iter().enumerate() {
            match w.await? {
                Ok(_) => {}
                // ruling M4c-Q83: it may have reached the old leader, so it is not resent.
                Err(CallError::Remote(e)) => {
                    assert_eq!(e, format!("{PREFIX}the leader changed during the call"));
                    failed.push(k);
                }
                Err(e) => panic!("w{k}: {e:?}"),
            }
        }
        // ruling M4c-Q113: the 65th sees the new leader after its wait and goes there.
        last.await??;
        let new = c.wait_leader(&rest).await?;
        assert!(has(&c, new, "x0"));
        for k in (0..64).filter(|k| !failed.contains(k)) {
            assert!(has(&c, new, &format!("w{k}")), "w{k}");
        }
        let named: String = de(&rpc(&addr(f), "Status.Leader", &EMPTY_MAP).await?);
        assert_eq!(named, addr(new));
        Ok(())
    });
    cc.run(&mut sim);
}
