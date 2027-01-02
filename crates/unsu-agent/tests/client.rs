//! A client agent and its servers on turmoil (rulings M9-Q2 to Q5).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

#[path = "../../unsu-server/tests/support/mod.rs"]
mod support;

#[path = "client/cache.rs"]
mod cache;
#[path = "client/sync.rs"]
mod sync;
#[path = "client/views.rs"]
mod views;

use std::collections::BTreeMap;
use std::io::Cursor;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kiyome_core::Env;
use kiyome_gossip::{MemberStatus, TurmoilTransport};
use kiyome_rpc::TurmoilNet;
use kiyome_testkit::{SeededRng, SeqIdGen};
use support::{
    Cluster, NodeOpts, PORT, Pki, Result, SERF_LAN, SimClock, archive_with, host, isolate,
    node_uuid, sim, transfer_to, wait_until, within,
};
use tokio::io::AsyncReadExt as _;
use tokio::task::JoinSet;
use tokio::time::Instant;
use unsu_agent::{Client, ClientNode, ClientOptions, Group, NO_ADDRESSES, Upstream};
use unsu_config::{Config, Source, Sources, load};
use unsu_rpc::{FORWARDED, Method, NO_SERVERS, Request, decode_request};
use unsu_server::{GossipSockets, RawReply, StartError};
use unsu_state::KvRead as _;
use unsu_structs::go::Bytes;
use unsu_structs::{
    DirEntry, IndexedCoordinates, IndexedDirEntries, KVSRequest, KeyRequest, NodeSpecificRequest,
    SnapshotRequest,
};

type Agent = ClientNode<TurmoilTransport>;

const S: Duration = Duration::from_secs(1);
/// `performance.rpc_hold_timeout` by default (config.md §5.7).
const HOLD: Duration = Duration::from_secs(7);
/// The host of the client agent.
const C1: &str = "c1";

fn ip(host: &str) -> String {
    turmoil::lookup(host).to_string()
}

/// The config of a client agent on `host` with its data in `dir`, which joins the servers `to`.
fn config(dir: &Path, host: &str, to: &[usize], hcl: &str) -> Arc<Config> {
    let to: Vec<String> = to
        .iter()
        .map(|i| format!("{:?}", ip(&support::host(*i))))
        .collect();
    let mut s = Sources::default();
    s.sources.push(Source::Hcl(format!(
        "data_dir = \"{}\"\nbind_addr = \"{}\"\nretry_join = [{}]\nretry_interval = \"1s\"\n\
         node_name = \"{C1}\"\n{hcl}",
        dir.display(),
        ip(host),
        to.join(", ")
    )));
    Arc::new(load(&s).unwrap().config)
}

/// Starts a client agent on `host`, on which this runs; `last` is its group before.
async fn agent(host: &str, cfg: Arc<Config>, last: Option<Group>) -> Result<Agent> {
    let seed = host.bytes().map(u64::from).sum();
    let env = Env::new(
        Arc::new(SimClock::new(0)),
        Arc::new(SeededRng::new(seed)),
        Arc::new(SeqIdGen::default()),
    );
    let lan = (
        turmoil::net::UdpSocket::bind(("0.0.0.0", SERF_LAN)).await?,
        turmoil::net::TcpListener::bind(("0.0.0.0", SERF_LAN)).await?,
    );
    let gossip = GossipSockets {
        transport: TurmoilTransport,
        lan,
        wan: None,
    };
    let mut opts = ClientOptions::from_config(cfg, &SeqIdGen::default())?;
    opts.group = last;
    Ok(Box::pin(ClientNode::start(TurmoilNet, gossip, opts, env)).await?)
}

/// Runs `test` on the host of a client agent of `n` servers, once it knows them all.
fn with_servers<F: Future<Output = Result> + 'static>(
    secs: u64,
    n: usize,
    hcl: &str,
    test: impl FnOnce(Cluster, Agent) -> F + 'static,
) {
    let opts = NodeOpts {
        n,
        hcl: hcl.to_owned(),
        ..NodeOpts::default()
    };
    with_cluster(secs, &opts, hcl, test);
}

/// As [`with_servers`] with the servers of `opts`; `hcl` is for the agent.
fn with_cluster<F: Future<Output = Result> + 'static>(
    secs: u64,
    opts: &NodeOpts,
    hcl: &str,
    test: impl FnOnce(Cluster, Agent) -> F + 'static,
) {
    let (mut sim, n) = (sim(secs), opts.n);
    let c = Cluster::start_nodes(&mut sim, opts);
    let (cluster, hcl) = (c.clone(), hcl.to_owned());
    sim.client(C1, async move {
        let dir = tempfile::tempdir()?;
        c.started().await?;
        c.wait_leader(&c.all()).await?;
        let a = agent(C1, config(dir.path(), C1, &c.all(), &hcl), None).await?;
        let known = || a.client().stats()["consul"]["known_servers"] == n.to_string();
        wait_until("the agent to know every server", known).await?;
        // The leader has registered every node, so nothing more changes the catalog.
        let registered = || {
            c.all().iter().all(|i| {
                let snap = c.server(*i).unwrap().reader().snapshot();
                snap.node(C1).is_some() && c.all().iter().all(|j| snap.node(&host(*j)).is_some())
            })
        };
        wait_until("the catalog to have every node", registered).await?;
        test(c, a).await
    });
    cluster.run(&mut sim);
}

/// The server that `client` asks now, as a host number.
fn asked(client: &Client, c: &Cluster) -> usize {
    let addr = client.server().expect("a server");
    let is = |i: &usize| format!("{}:{PORT}", ip(&host(*i))) == addr;
    (1..=c.n).find(is).expect("one of the cluster")
}

fn kv_write(key: &str, value: &[u8]) -> Request {
    Request::KvsApply(Box::new(KVSRequest {
        op: "set".into(),
        dir_ent: DirEntry {
            key: key.into(),
            value: Some(Bytes(value.to_vec())),
            ..DirEntry::default()
        },
        ..KVSRequest::default()
    }))
}

fn kv_read(key: &str, index: u64, wait: Duration) -> Request {
    Request::KvsGet(Box::new(KeyRequest {
        key: key.into(),
        min_query_index: index,
        max_query_time: i64::try_from(wait.as_nanos()).unwrap(),
        ..KeyRequest::default()
    }))
}

async fn decode<T: serde::de::DeserializeOwned>(reply: RawReply) -> Result<T> {
    let permit = reply.permit().await;
    Ok(reply.decode(&permit)?)
}

/// The value of `key`, read by the agent, and its `ModifyIndex`.
async fn value(client: &Client, request: Request) -> Result<(Vec<u8>, u64)> {
    let mut found: IndexedDirEntries = decode(client.call(request).await?).await?;
    let entry = found
        .entries
        .as_mut()
        .and_then(Vec::pop)
        .ok_or("no entry")?;
    Ok((entry.value.unwrap_or_default().0, entry.modify_index))
}

// req: WIRE-002, AGT-001 (ruling M9-Q4)
#[test]
fn every_method_answers_as_through_a_follower() {
    with_servers(120, 3, "", |c, a| async move {
        let leader = c.leader(&c.all()).ok_or("no leader")?;
        let follower = c.server(if leader == 1 { 2 } else { 1 }).unwrap();
        let me = SocketAddr::from(([127, 0, 0, 1], 0));
        let client = a.client();
        client.call(kv_write("a", b"1")).await?;
        for method in Method::ALL {
            // The empty map: every field has its zero value.
            let request = || decode_request(method, &[0x80]).unwrap();
            let theirs = follower.call(request(), me).await;
            let ours = client.call(request()).await;
            let what = method.name();
            match (ours, theirs) {
                (Ok(ours), Ok(theirs)) => {
                    // Its numbers change from call to call.
                    let varies = [
                        Method::StatusRaftStats,
                        Method::OperatorServerHealth,
                        Method::OperatorAutopilotState,
                        // Each server answers it itself, with its `LastContact` (ruling M13-Q17).
                        Method::OperatorUsage,
                        Method::InternalEventFire,
                    ];
                    if !varies.contains(&method) {
                        assert_eq!(ours.bytes(), theirs.bytes(), "{what}");
                    }
                }
                // rpc.md §9.4: a prefix from each agent on the way.
                (Err(ours), Err(theirs)) => {
                    let bare = |e: &str| e.replace(FORWARDED, "");
                    assert!(ours.starts_with(FORWARDED), "{what}: {ours}");
                    assert_eq!(bare(&ours), bare(&theirs), "{what}");
                }
                (ours, theirs) => panic!(
                    "{what}: {:?}, a follower {:?}",
                    ours.map(|r| r.len()),
                    theirs.map(|r| r.len())
                ),
            }
        }
        assert_eq!(value(client, kv_read("a", 0, S)).await?.0, b"1");
        Ok(())
    });
}

// req: WIRE-002 (ruling M5-Q50)
#[test]
fn too_large_a_request_is_refused_here() {
    with_servers(60, 1, "", |_, a| async move {
        let e = a.client().call(kv_write("a", &vec![0; 5 << 20])).await;
        assert_eq!(e.err().as_deref(), Some(unsu_server::REQUEST_TOO_LARGE));
        Ok(())
    });
}

// req: WIRE-002 (ruling M9-Q5)
#[test]
fn a_lost_write_is_not_repeated() {
    with_servers(200, 3, "", |c, a| async move {
        let client = a.client();
        client.call(kv_write("a", b"0")).await?;
        let i = asked(client, &c);
        let others: Vec<usize> = c.all().into_iter().filter(|j| *j != i).collect();
        // The server gets the request, and its answer is lost.
        turmoil::partition_oneway(host(i), C1);
        let start = Instant::now();
        let e = client
            .call(kv_write("a", b"1"))
            .await
            .err()
            .ok_or("an answer")?;
        assert!(start.elapsed() <= 3 * HOLD + S, "{:?}", start.elapsed());
        let want = "RPC call timed out; the write may have been done";
        assert_eq!(e, format!("{FORWARDED}{want}"));
        let read = |j: &usize| {
            let snap = c.server(*j).unwrap().reader().snapshot();
            let entry = snap.kv_get("a").0.unwrap();
            (
                entry.value.clone().unwrap_or_default().0,
                entry.modify_index,
            )
        };
        let once = read(&others[0]);
        assert_eq!(once.0, b"1", "it was done");
        // The next request goes elsewhere, and nothing has repeated the write.
        assert_ne!(asked(client, &c), i);
        assert_eq!(value(client, kv_read("a", 0, S)).await?, once);
        tokio::time::sleep(30 * S).await;
        assert_eq!(read(&others[0]), once);
        Ok(())
    });
}

// req: WIRE-002, RFT-004 (rulings M9-Q5, M16-Q17)
#[test]
fn a_write_without_a_commit_says_so_and_is_not_repeated() {
    // With the default timings a leader goes on for 10 s without a majority, which is longer than the
    // hold.
    let opts = NodeOpts {
        n: 5,
        performance: "raft_multiplier = 5".to_owned(),
        ..NodeOpts::default()
    };
    for through_a_follower in [false, true] {
        with_cluster(300, &opts, "", move |c, a| async move {
            let client = a.client();
            client.call(kv_write("a", b"0")).await?;
            let i = asked(client, &c);
            let mut leader = c.wait_leader(&c.all()).await?;
            if (leader != i) != through_a_follower {
                let to = if through_a_follower { i % c.n + 1 } else { i };
                transfer_to(leader, Some(&node_uuid(to).to_string())).await??;
                let leads = || c.leader(&c.all()) == Some(to);
                wait_until("the other leader", leads).await?;
                leader = to;
            }
            client.call(kv_write("a", b"1")).await?;
            assert_eq!(asked(client, &c), i);
            let cut = |j: &usize| *j != leader && *j != i;
            let mut rest: Vec<usize> = c.all().into_iter().filter(cut).collect();
            rest.truncate(3);
            let log = |i: usize| c.server(i).unwrap().metrics().borrow().last_log_index;
            let before = log(leader);
            if through_a_follower {
                isolate(leader, &rest);
                isolate(i, &rest);
            } else {
                let rest: Vec<usize> = c.all().into_iter().filter(|j| *j != i).collect();
                isolate(leader, &rest);
            }
            let start = Instant::now();
            let e = client.call(kv_write("a", b"2")).await;
            let e = e.err().ok_or("an answer")?;
            let took = start.elapsed();
            assert!(took >= HOLD && took < HOLD + S, "{took:?}");
            let text = e.trim_start_matches(FORWARDED);
            assert_eq!(text, unsu_rpc::NO_COMMIT, "{e}");
            assert!(e.starts_with(FORWARDED));
            // The leader has it once.
            tokio::time::sleep(S).await;
            assert_eq!(log(leader), before.map(|n| n + 1));
            Ok(())
        });
    }
}

// req: WIRE-002 (ruling M9-Q5)
#[test]
fn a_write_that_was_not_sent_goes_to_the_next_server() {
    with_servers(120, 3, "", |c, a| async move {
        let client = a.client();
        client.call(kv_write("a", b"0")).await?;
        let i = asked(client, &c);
        c.crash(i);
        // The session has ended, and gossip has not said so yet.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let start = Instant::now();
        client.call(kv_write("a", b"1")).await?;
        assert!(start.elapsed() <= HOLD, "{:?}", start.elapsed());
        assert_ne!(asked(client, &c), i);
        Ok(())
    });
}

/// A read, and a blocking read that waits, while the server that both ask is lost by `lose`: each is
/// answered by another one within `limit`.
async fn reads_go_on(
    c: Cluster,
    a: Agent,
    limit: Duration,
    lose: impl Fn(&Cluster, usize),
) -> Result {
    let client = a.client();
    client.call(kv_write("a", b"1")).await?;
    let (_, index) = value(client, kv_read("a", 0, S)).await?;
    let blocked = {
        let client = client.clone();
        tokio::spawn(async move {
            let read = value(&client, kv_read("a", index, 60 * S)).await;
            read.map_err(|e| e.to_string())
        })
    };
    tokio::time::sleep(S).await;
    let i = asked(client, &c);
    lose(&c, i);
    let start = Instant::now();
    assert_eq!(value(client, kv_read("a", 0, S)).await?.0, b"1");
    assert!(start.elapsed() <= limit, "{:?}", start.elapsed());
    assert_ne!(asked(client, &c), i);
    client.call(kv_write("a", b"2")).await?;
    let woken = Instant::now();
    assert_eq!(blocked.await??.0, b"2");
    assert!(woken.elapsed() <= S, "{:?}", woken.elapsed());
    Ok(())
}

// req: WIRE-002 (ruling M9-Q5)
#[test]
fn a_read_survives_a_server_that_stops() {
    with_servers(200, 3, "", |c, a| {
        // The leader may be the one: then the next waits for an election.
        reads_go_on(c, a, HOLD, Cluster::crash)
    });
}

// req: WIRE-002 (ruling M9-Q5)
#[test]
fn a_read_survives_a_server_that_freezes() {
    with_servers(200, 3, "", |c, a| {
        // Until gossip calls it failed.
        reads_go_on(c, a, 20 * S, |c, i| {
            support::isolate(
                i,
                &c.all().into_iter().filter(|j| *j != i).collect::<Vec<_>>(),
            );
            turmoil::partition(host(i), C1);
        })
    });
}

// req: WIRE-002 (ruling M9-Q4)
#[test]
fn three_hundred_blocking_reads_at_once() {
    with_servers(120, 3, "", |c, a| async move {
        let client = a.client();
        client.call(kv_write("a", b"1")).await?;
        let (_, index) = value(client, kv_read("a", 0, S)).await?;
        let mut reads = JoinSet::new();
        for _ in 0..300 {
            let client = client.clone();
            reads.spawn(async move { client.call(kv_read("a", index, 60 * S)).await.map(drop) });
        }
        let waiting = || {
            c.all()
                .iter()
                .map(|i| c.server(*i).unwrap().blocking_reads())
                .sum::<usize>()
        };
        wait_until("all to wait", || waiting() == 300).await?;
        // They do not hold up another request.
        let start = Instant::now();
        client.call(kv_write("a", b"2")).await?;
        assert!(start.elapsed() < S);
        while let Some(read) = reads.join_next().await {
            read??;
        }
        assert!(start.elapsed() < 2 * S, "{:?}", start.elapsed());
        Ok(())
    });
}

// req: AGT-001 (ruling M9-Q5, agent.md §7.1)
#[test]
fn without_a_server_the_answer_comes_at_once() {
    let mut sim = sim(60);
    sim.client(C1, async {
        let dir = tempfile::tempdir()?;
        let a = agent(C1, config(dir.path(), C1, &[], ""), None).await?;
        let start = Instant::now();
        let client = a.client();
        for request in [kv_write("a", b"1"), kv_read("a", 1, 60 * S)] {
            assert_eq!(
                client.call(request).await.err().as_deref(),
                Some(NO_SERVERS)
            );
        }
        let e = client.transfer_leadership(None).await;
        assert_eq!(e, Err(NO_ADDRESSES.to_owned()));
        let none = SnapshotRequest::default;
        let e = client.save_snapshot(none()).await.err();
        assert_eq!(e.as_deref(), Some(NO_SERVERS));
        let e = client.restore_snapshot(none(), Cursor::new(vec![])).await;
        assert_eq!(e, Err(NO_SERVERS.to_owned()));
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(*a.group().borrow(), None);
        let own = a.membership().lan().local_member().tags;
        assert_eq!(
            std::fs::read_to_string(dir.path().join("node-id"))?,
            own["id"]
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: AGT-001 (ruling M9-Q5)
#[test]
fn servers_that_cannot_be_reached_are_tried_for_the_hold() {
    with_servers(120, 1, "", |c, a| async move {
        c.crash(1);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let client = a.client();
        // The session that stood has the request: it is lost, and the next ones cannot be sent.
        let start = Instant::now();
        let e = client
            .call(kv_read("a", 0, S))
            .await
            .err()
            .ok_or("an answer")?;
        assert!(e.starts_with(FORWARDED) && e != NO_SERVERS, "{e}");
        assert!(start.elapsed() <= HOLD + S, "{:?}", start.elapsed());
        // Gossip has called it failed or will: from then on there is none.
        let failed = || client.server().is_none();
        within(30 * S, "the server to be failed", failed).await?;
        let start = Instant::now();
        assert_eq!(
            client.call(kv_read("a", 0, S)).await.err().as_deref(),
            Some(NO_SERVERS)
        );
        assert_eq!(start.elapsed(), Duration::ZERO);
        Ok(())
    });
}

/// The only server of the group `own` of `a` goes: it asks no server of the others, and says so.
async fn asks_nobody_else(a: &Agent, logs: &support::capture::Logs, own: &Group) -> Result {
    let said = || logs.count(tracing::Level::WARN, "only servers of another cluster");
    assert_eq!(said(), 0);
    let none = || a.client().server().is_none();
    within(30 * S, "its server to fail", none).await?;
    for _ in 0..20 {
        assert!(none());
        tokio::time::sleep(S).await;
    }
    assert_eq!(said(), 1);
    assert_eq!(a.group().borrow().as_ref(), Some(own));
    Ok(())
}

// req: AGT-001 (ruling M9-Q3)
#[test]
fn an_agent_stays_with_its_group() {
    let mut sim = sim(300);
    // Three clusters of one server; the first and the third meet the second later.
    let opts = NodeOpts {
        n: 3,
        expect: 1,
        start_after: vec![20 * S, Duration::ZERO, 20 * S],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cluster = c.clone();
    let logs = support::capture::Logs::default();
    let seen = logs.clone();
    sim.client(C1, async move {
        let dir = tempfile::tempdir()?;
        wait_until("the first server", || c.server(2).is_some()).await?;
        c.wait_leader(&[2]).await?;
        let a = agent(C1, config(dir.path(), C1, &[2], ""), None).await?;
        let first = format!("{}:{PORT}", ip(&host(2)));
        let asks = |a: &Agent| a.client().server().as_deref() == Some(first.as_str());
        wait_until("the agent to know its server", || asks(&a)).await?;
        let mut group = a.group();
        let own = group.wait_for(Option::is_some).await?.clone().unwrap();
        assert_eq!(
            Some(own.as_str()),
            c.server(2)
                .unwrap()
                .group()
                .map(|g| unsu_rpc::group_hex(&g))
                .as_deref()
        );
        let all = |a: &Agent| {
            let members = a.membership().lan().members();
            members
                .iter()
                .filter(|m| m.status == MemberStatus::Alive)
                .count()
                == 4
        };
        within(60 * S, "one pool", || {
            all(&a)
                && [1, 3]
                    .iter()
                    .all(|i| c.server(*i).is_some_and(|s| s.group().is_some()))
        })
        .await?;
        // Another one would be taken by an agent that does not remember.
        let groups = |i: usize| {
            c.server(i)
                .unwrap()
                .group()
                .map(|g| unsu_rpc::group_hex(&g))
        };
        let last = (1..=3).filter_map(groups).max();
        assert_ne!(
            last.as_deref(),
            Some(own.as_str()),
            "the test needs another seed"
        );
        for i in 0..70 {
            assert!(asks(&a));
            a.client()
                .call(kv_write("a", format!("{i}").as_bytes()))
                .await?;
            tokio::time::sleep(S).await;
        }
        let said = seen.count(tracing::Level::WARN, "servers of several clusters");
        assert_eq!(said, 2, "each minute");
        // Over a restart as well.
        let last = a.group().borrow().clone();
        a.shutdown(false).await;
        let a = agent(C1, config(dir.path(), C1, &[1, 2, 3], ""), last).await?;
        wait_until("one pool again", || {
            all(&a) && a.client().server().is_some()
        })
        .await?;
        for _ in 0..20 {
            assert!(asks(&a));
            tokio::time::sleep(S).await;
        }
        for i in [1, 3] {
            assert!(
                c.server(i)
                    .unwrap()
                    .reader()
                    .snapshot()
                    .kv_get("a")
                    .0
                    .is_none()
            );
        }
        c.crash(2);
        asks_nobody_else(&a, &seen, &own).await
    });
    tracing::subscriber::with_default(logs, || cluster.run(&mut sim));
}

// req: AGT-001, API-007 (ruling M9-Q3)
#[test]
fn force_leave_releases_the_group() {
    let mut sim = sim(300);
    // Two clusters of one server; the second meets the first later.
    let opts = NodeOpts {
        n: 2,
        expect: 1,
        start_after: vec![Duration::ZERO, 20 * S],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cluster = c.clone();
    sim.client(C1, async move {
        let dir = tempfile::tempdir()?;
        wait_until("the first server", || c.server(1).is_some()).await?;
        c.wait_leader(&[1]).await?;
        let a = agent(C1, config(dir.path(), C1, &[1], ""), None).await?;
        let server = |i: usize| Some(format!("{}:{PORT}", ip(&host(i))));
        let asks = |i| a.client().server() == server(i);
        wait_until("the agent to know its server", || asks(1)).await?;
        let alive = || a.gossip().alive() == 3;
        within(60 * S, "one pool", || {
            alive() && c.server(2).is_some_and(|s| s.group().is_some())
        })
        .await?;
        let members = a.membership().lan().members();
        let first = members
            .iter()
            .find(|m| m.addr.ip() == turmoil::lookup(host(1)));
        let first = first.unwrap().name.clone();
        c.crash(1);
        let none = || a.client().server().is_none();
        within(30 * S, "its server to fail", none).await?;
        for _ in 0..10 {
            assert!(none());
            tokio::time::sleep(S).await;
        }
        // Who says that it does not come back lets the agent go to the other cluster.
        a.gossip().force_leave(false, &first, false).await?;
        within(30 * S, "the other server", || asks(2)).await
    });
    cluster.run(&mut sim);
}

// req: AGT-001 (ruling M9-Q3)
#[test]
fn a_server_that_leaves_is_asked_no_more() {
    with_servers(120, 3, "", |c, a| async move {
        let client = a.client();
        client.call(kv_write("a", b"1")).await?;
        let i = asked(client, &c);
        let left = Arc::new(AtomicBool::new(false));
        let (cluster, done) = (c.clone(), Arc::clone(&left));
        tokio::spawn(async move {
            cluster.shutdown_node(i, true).await.unwrap();
            done.store(true, Ordering::SeqCst);
        });
        let (mut n, mut other) = (0, 0);
        while !left.load(Ordering::SeqCst) || other < 20 {
            // No read fails while it goes.
            assert_eq!(value(client, kv_read("a", 0, S)).await?.0, b"1", "read {n}");
            n += 1;
            if left.load(Ordering::SeqCst) {
                assert_ne!(asked(client, &c), i);
                other += 1;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(client.stats()["consul"]["known_servers"], "2");
        Ok(())
    });
}

// req: WIRE-007, AGT-001 (ruling M9-Q4)
#[test]
fn snapshots_and_transfers_go_through() {
    with_servers(200, 3, "", |c, a| async move {
        let agent = Upstream::from(a.client().clone());
        assert!(agent.server().is_none());
        a.client().call(kv_write("a", b"1")).await?;
        for allow_stale in [false, true] {
            let request = SnapshotRequest {
                allow_stale,
                ..SnapshotRequest::default()
            };
            let (reply, mut archive) = agent.save_snapshot(request.clone()).await?;
            assert!(reply.index > 0);
            // One at a time.
            let e = agent.save_snapshot(request).await.err();
            assert_eq!(e.as_deref(), Some("a snapshot save is already running"));
            let mut saved = Vec::new();
            archive.read_to_end(&mut saved).await?;
            let names: Vec<_> = support::members(&saved)
                .into_iter()
                .map(|(n, _)| n)
                .collect();
            assert!(names.contains(&"state.bin".to_owned()), "{names:?}");
            drop(archive);
            tokio::time::sleep(S).await;
        }
        let new = archive_with(500, &[("a".into(), b"2".to_vec())]);
        agent
            .restore_snapshot(SnapshotRequest::default(), Cursor::new(new.clone()))
            .await?;
        assert_eq!(value(a.client(), kv_read("a", 0, S)).await?.0, b"2");
        let cut = new[..new.len() / 2].to_vec();
        let e = agent
            .restore_snapshot(SnapshotRequest::default(), Cursor::new(cut))
            .await;
        assert!(e.unwrap_err().starts_with("failed to read snapshot file: "));

        let before = c.leader(&c.all()).ok_or("no leader")?;
        agent.transfer_leadership(None).await?;
        let moved = || c.leader(&c.all()).is_some_and(|l| l != before);
        within(10 * S, "another leader", moved).await?;
        let e = agent.transfer_leadership(Some("x")).await.unwrap_err();
        assert!(!e.contains("grpc"), "{e}");
        Ok(())
    });
}

// req: AGT-001, WIRE-002 (gossip.md §4; ruling M9-Q2)
#[test]
fn the_tags_are_those_of_a_client() {
    with_servers(60, 1, "", |c, _a| async move {
        let path = "../../fixtures/wire/gossip/consul-2.1.1-lan-client-tags.json";
        let golden: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(path)?)?;
        let mut want: BTreeMap<String, String> =
            serde_json::from_value(golden["member"]["Tags"].clone())?;
        let seen = c.node(1).unwrap().membership().lan().members();
        let own = seen.into_iter().find(|m| m.name == C1).ok_or("not there")?;
        let mut tags = own.tags;
        let version = |t: &mut BTreeMap<String, String>| {
            let build = t.remove("build").unwrap();
            build.split(':').next().unwrap().to_owned()
        };
        assert_eq!(version(&mut tags), version(&mut want));
        assert!(tags.remove("unsu").is_some());
        let id = tags.insert("id".into(), "<node-id>".into()).unwrap();
        assert_eq!(tags, want);
        uuid::Uuid::parse_str(&id)?;
        Ok(())
    });
}

// req: AGT-004 (gossip.md §13.7; ruling M9-Q2)
#[test]
fn a_second_agent_with_the_name_gives_up() {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 3,
            ..NodeOpts::default()
        },
    );
    let cluster = c.clone();
    let first = c.clone();
    let joined = Arc::new(AtomicBool::new(false));
    let there = Arc::clone(&joined);
    sim.host(C1, move || {
        let (c, there) = (first.clone(), Arc::clone(&there));
        async move {
            let dir = tempfile::tempdir()?;
            c.started().await?;
            let a = agent(C1, config(dir.path(), C1, &[1], ""), None).await?;
            let all = || a.membership().lan().members().len() == 4;
            wait_until("the pool", all).await?;
            tokio::time::sleep(5 * S).await;
            there.store(true, Ordering::SeqCst);
            tokio::time::sleep(60 * S).await;
            assert_eq!(*a.fatal().borrow(), None);
            std::future::pending::<()>().await;
            Ok(())
        }
    });
    sim.client("c2", async move {
        let dir = tempfile::tempdir()?;
        wait_until("the first", || joined.load(Ordering::SeqCst)).await?;
        let id = "node_id = \"00000000-0000-4000-8000-00000000c002\"";
        let a = agent("c2", config(dir.path(), "c2", &[1], id), None).await?;
        let mut fatal = a.fatal();
        let why = tokio::time::timeout(30 * S, fatal.wait_for(Option::is_some))
            .await??
            .clone();
        let why = why.unwrap();
        assert!(
            why.contains("\"c1\"") && why.contains("name conflict"),
            "{why}"
        );
        a.shutdown(true).await;
        // The first one stays.
        let seen = c.node(1).unwrap().membership().lan().members();
        let own = seen.iter().find(|m| m.name == C1).ok_or("not there")?;
        assert_eq!(
            (own.status, own.addr.ip().to_string()),
            (MemberStatus::Alive, ip(C1))
        );
        tokio::time::sleep(30 * S).await;
        Ok(())
    });
    cluster.run(&mut sim);
}

// req: AGT-004 (server.md §8.2; server.md §5.3, ruling M9-Q13)
#[test]
fn its_coordinate_goes_out_and_a_leave_takes_the_node_away() {
    with_servers(120, 3, "", |c, a| async move {
        let node = Request::CoordinateNode(Box::new(NodeSpecificRequest {
            node: C1.into(),
            ..NodeSpecificRequest::default()
        }));
        // 15 to 30 s, and the leader's next flush.
        tokio::time::sleep(37 * S).await;
        let found: IndexedCoordinates = decode(a.client().call(node).await?).await?;
        let own = found.coordinates.unwrap_or_default();
        assert_eq!(
            own.iter().map(|c| c.node.as_str()).collect::<Vec<_>>(),
            [C1]
        );
        a.shutdown(true).await;
        let gone = || {
            let snap = c.server(1).unwrap().reader().snapshot();
            snap.node(C1).is_none()
        };
        within(5 * S, "the node to go", gone).await
    });
}

// req: WIRE-002, WIRE-006
#[test]
fn it_speaks_tls_as_a_follower_does() {
    let pki = Pki::new();
    let hcl = pki.hcl("verify_incoming = true\n    verify_server_hostname = true");
    with_servers(120, 3, &hcl, |c, a| async move {
        let client = a.client();
        client.call(kv_write("a", b"1")).await?;
        assert_eq!(value(client, kv_read("a", 0, S)).await?.0, b"1");
        client.transfer_leadership(None).await?;
        let (_, mut archive) = client.save_snapshot(SnapshotRequest::default()).await?;
        tokio::io::copy(&mut archive, &mut tokio::io::sink()).await?;
        // Without TLS nothing gets through.
        let plain = support::rpc(&support::addr(1), "Status.Leader", &[0x80]).await;
        assert!(plain.is_err());
        let _ = (c, pki);
        Ok(())
    });
}

// req: WIRE-006 (ruling M9-Q4)
#[test]
fn a_client_with_the_ca_alone_is_served_unless_the_servers_want_a_certificate() {
    for (extra, served) in [
        ("verify_server_hostname = true", true),
        ("verify_incoming = true", false),
    ] {
        let pki = Pki::new();
        let own = pki.ca_only("verify_server_hostname = true");
        let mut sim = sim(120);
        let opts = NodeOpts {
            n: 1,
            hcl: pki.hcl(extra),
            ..NodeOpts::default()
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        let cluster = c.clone();
        let logs = support::capture::Logs::default();
        let seen = logs.clone();
        sim.client(C1, async move {
            let dir = tempfile::tempdir()?;
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let a = agent(C1, config(dir.path(), C1, &[1], &own), None).await?;
            let known = || a.client().server().is_some();
            wait_until("the agent to know the server", known).await?;
            let read = a.client().call(kv_read("a", 0, S)).await;
            let said = seen.count(tracing::Level::WARN, "this agent has no certificate");
            let want = if served { (true, 0) } else { (false, 1) };
            assert_eq!((read.is_ok(), said), want, "{:?}", read.err());
            Ok(())
        });
        tracing::subscriber::with_default(logs, || cluster.run(&mut sim));
        drop(pki);
    }
}

// req: WIRE-001, SEC-004
#[test]
fn a_wrong_key_joins_nobody() {
    let key = |byte: &str| format!("encrypt = \"{}\"", byte.repeat(43) + "=");
    let mut sim = sim(60);
    let opts = NodeOpts {
        n: 1,
        hcl: key("A"),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let cluster = c.clone();
    sim.client(C1, async move {
        let dir = tempfile::tempdir()?;
        c.started().await?;
        let hcl = format!("{}\nretry_max = 3", key("M").replace("M=", "I="));
        let a = agent(C1, config(dir.path(), C1, &[1], &hcl), None).await?;
        let mut fatal = a.fatal();
        // config.md §9.2
        let why = fatal.wait_for(Option::is_some).await?.clone();
        assert_eq!(
            why.as_deref(),
            Some("agent: max join LAN retry exhausted, exiting")
        );
        assert_eq!(a.membership().lan().members().len(), 1);
        assert_eq!(c.node(1).unwrap().membership().lan().members().len(), 1);
        Ok(())
    });
    cluster.run(&mut sim);
}

// req: AGT-001
#[test]
fn a_start_that_cannot_work_is_refused() {
    let mut sim = sim(10);
    sim.client(C1, async {
        let dir = tempfile::tempdir()?;
        let options = |hcl: &str| {
            let cfg = config(dir.path(), C1, &[], hcl);
            ClientOptions::from_config(cfg, &SeqIdGen::default())
        };
        let cloud = "retry_join = [\"provider=aws tag_key=x\"]";
        let hcl = cloud.to_owned();
        let mut s = Sources::default();
        s.sources.push(Source::Hcl(format!(
            "data_dir = {:?}\nbind_addr = \"10.0.0.1\"\n{hcl}",
            dir.path()
        )));
        let cfg = Arc::new(load(&s).unwrap().config);
        let e = ClientOptions::from_config(cfg, &SeqIdGen::default()).err();
        assert!(matches!(e, Some(StartError::CloudAutoJoin)), "{e:?}");
        let e = options("node_id = \"x\"").err();
        assert!(matches!(e, Some(StartError::NodeId(_))), "{e:?}");
        let e = options("tls { internal_rpc { verify_outgoing = true } }").err();
        assert!(e.unwrap().to_string().contains("ca_file or ca_path"));
        let e = options("tls { internal_rpc { verify_incoming = true } }").err();
        assert!(matches!(e, Some(StartError::TlsMaterial(_))), "{e:?}");
        // The Raft data that a server left here belongs to its ID.
        std::fs::create_dir_all(dir.path().join("raft"))?;
        std::fs::write(
            dir.path().join("node-id"),
            "00000000-0000-4000-8000-000000000001",
        )?;
        let id = "node_id = \"00000000-0000-4000-8000-000000000002\"";
        let e = agent(C1, config(dir.path(), C1, &[], id), None).await.err();
        assert!(e.unwrap().to_string().contains("there is Raft data"));
        Ok(())
    });
    sim.run().unwrap();
}
