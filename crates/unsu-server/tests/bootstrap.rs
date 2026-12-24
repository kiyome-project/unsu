//! `bootstrap_expect` (Task 11): servers wait for the expected number of unsu servers, ask each
//! other for their Raft peers, and initialise Raft with one identical voter map (`server.md` §3;
//! rulings M4d-Q24, Q34).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use kiyome_gossip::{Pool, TurmoilTransport};
use kiyome_raft::openraft::ServerState;
use kiyome_rpc::{SessionConfig, TurmoilNet, serve_session};
use kiyome_testkit::SeqIdGen;
use serde_json::Value;
use support::{
    Cluster, NodeOpts, PORT, Result, SERF_LAN, alive, call, capture, config, env, host, ip_addr,
    node_uuid, sim, until, wait_until, within,
};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;
use unsu_server::{Bootstrap, NodeOptions, Server, ServerOptions, gossip_options};

/// `GET /v1/agent/members` of a 2.1.1 server, LAN pool (`gossip.md` §4).
const SERVER_TAGS: &str =
    include_str!("../../../fixtures/wire/gossip/consul-2.1.1-lan-server-tags.json");

// server.md §3
const RAFT_DATA: &str = "Raft data found, disabling bootstrap mode";
const CONFLICT: &str =
    "Member has a conflicting expect value. All nodes should expect the same number.";
const BOOTSTRAP_MEMBER: &str = "Member has bootstrap mode. Expect disabled.";
const EXISTING: &str = "Existing Raft peers reported by server, disabling bootstrap mode";
const FOUND: &str = "Found expected number of peers, attempting bootstrap";

/// unsu text (ruling M4d-Q97).
const GROUPED: &str = "server is in a Raft group: not bootstrapping while it is there";

const S: Duration = Duration::from_secs(1);

/// `n` servers with `bootstrap_expect` `expect`, hosts 2.. retry-joining host 1 every second.
fn expecting(n: usize, expect: u32) -> NodeOpts {
    NodeOpts {
        n,
        expect,
        retry_join_to_first: true,
        hcl: "retry_interval = \"1s\"".into(),
        ..NodeOpts::default()
    }
}

/// The hosts among `among` that lead now.
fn leaders(c: &Cluster, among: &[usize]) -> Vec<usize> {
    let leads = |i: &usize| {
        c.server(*i)
            .is_some_and(|s| s.metrics().borrow().state == ServerState::Leader)
    };
    among.iter().copied().filter(leads).collect()
}

/// No host of `among` knows a leader.
fn leaderless(c: &Cluster, among: &[usize]) -> bool {
    among
        .iter()
        .all(|i| c.server(*i).is_some_and(|s| s.leader_addr().is_none()))
}

async fn peers(i: usize) -> Vec<String> {
    call(&ip_addr(i), "Status.Peers").await
}

/// How many captured lines contain `text`.
fn count(logs: &capture::Logs, text: &str) -> usize {
    logs.lines().iter().filter(|l| l.contains(text)).count()
}

/// The fixture server's tags with node ID `node_uuid(id)`, changed by `edit`.
fn server_tags(
    id: usize,
    edit: impl FnOnce(&mut BTreeMap<String, String>),
) -> BTreeMap<String, String> {
    let v: Value = serde_json::from_str(SERVER_TAGS).unwrap();
    let mut t: BTreeMap<String, String> =
        serde_json::from_value(v["member"]["Tags"].clone()).unwrap();
    t.insert("id".into(), node_uuid(id).to_string());
    edit(&mut t);
    t
}

/// What a [`member`] does once it joined.
#[derive(Clone, Copy)]
enum Then {
    /// Nothing more.
    Stay,
    /// Leaves gracefully at this time into the simulation.
    Leave(Duration),
    /// Serves an empty unsu `Server` on the RPC port from this time on, so it answers
    /// `Status.Peers` with `[]`.
    Serve(Duration),
    /// Answers every RPC call on the RPC port with an array of so many empty strings until this
    /// time, and with an empty array from then on.
    Crafted(u32, Duration),
}

/// The RPC router of [`Then::Crafted`].
#[derive(Clone, Copy)]
struct Crafted(u32, Duration);

impl kiyome_rpc::Router for Crafted {
    fn call(
        &self,
        _: String,
        _: Vec<u8>,
        _: SocketAddr,
    ) -> impl Future<Output = kiyome_rpc::Reply> + Send {
        let n: u32 = if turmoil::sim_elapsed().unwrap_or_default() >= self.1 {
            0
        } else {
            self.0
        };
        let mut v = vec![0xdd];
        v.extend(n.to_be_bytes());
        v.resize(v.len() + n as usize, 0xa0);
        std::future::ready(Ok(v))
    }
}

/// Serves [`Crafted`] on the RPC port: the multiplex byte, then a session.
async fn crafted(n: u32, until: Duration) -> Result {
    let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
    loop {
        let (mut io, peer) = listener.accept().await?;
        tokio::spawn(async move {
            if io.read_u8().await.is_ok() {
                let session = SessionConfig::default();
                let _ = serve_session(Box::new(io), peer, Crafted(n, until), session).await;
            }
        });
    }
}

/// A member that is a LAN pool on host `name`, with `tags`; it joins host 1 at once, then does
/// `then`.
fn member(
    sim: &mut turmoil::Sim<'_>,
    name: &'static str,
    id: usize,
    tags: BTreeMap<String, String>,
    then: Then,
) {
    sim.host(name, move || {
        let tags = tags.clone();
        async move {
            let ip = turmoil::lookup(name);
            let dir = tempfile::tempdir()?;
            let cfg = config(
                dir.path(),
                "",
                &format!(
                    "node_name = \"{name}\"\nnode_id = \"{}\"\nbind_addr = \"{ip}\"\n",
                    node_uuid(id)
                ),
            );
            let mut lan = gossip_options(&cfg, node_uuid(id), ip)?.lan;
            lan.serf.tags = tags;
            (lan.snapshot_path, lan.keyring_path) = (None, None);
            let (pool, _events) = Pool::start(
                TurmoilTransport,
                turmoil::net::UdpSocket::bind(("0.0.0.0", SERF_LAN)).await?,
                turmoil::net::TcpListener::bind(("0.0.0.0", SERF_LAN)).await?,
                lan,
                env(id),
                CancellationToken::new(),
            )
            .await?;
            let to = [format!("{}:{SERF_LAN}", turmoil::lookup(host(1)))];
            while pool.join(&to).await.is_err() {
                tokio::time::sleep(S).await;
            }
            let mut server = None;
            match then {
                Then::Stay => {}
                Then::Leave(t) => {
                    until(t).await;
                    pool.leave().await?;
                }
                Then::Crafted(n, t) => crafted(n, t).await?,
                Then::Serve(t) => {
                    until(t).await;
                    let opts = ServerOptions::from_config(cfg, &SeqIdGen::default())?;
                    let rpc = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
                    server = Some(Server::start(TurmoilNet, rpc, opts, env(id)).await?);
                }
            }
            std::future::pending::<()>().await;
            drop((pool, server));
            Ok(())
        }
    });
}

// req: RFT-004
#[test]
fn three_servers_with_expect_3_elect_one_leader() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &expecting(3, 3));
    sim.client("test", async move {
        c.started().await?;
        within(30 * S, "one leader", || leaders(&c, &c.all()).len() == 1).await?;
        let first = peers(1).await;
        assert_eq!(first.len(), 3, "{first:?}");
        for i in c.all() {
            assert!(first.contains(&ip_addr(i)), "{first:?}");
            assert_eq!(peers(i).await, first, "s{i}");
            assert_eq!(c.server(i).unwrap().peers(), first, "s{i}: all voters");
        }
        assert_eq!(leaders(&c, &c.all()).len(), 1);
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn two_of_three_do_not_bootstrap() -> Result {
    let mut sim = sim(100);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            start_after: vec![Duration::ZERO, Duration::ZERO, 60 * S],
            ..expecting(3, 3)
        },
    );
    sim.client("test", async move {
        until(30 * S).await;
        assert_eq!(alive(&c, 1), 2);
        assert!(leaderless(&c, &[1, 2]));
        assert_eq!(peers(1).await, Vec::<String>::new());
        assert_eq!(peers(2).await, Vec::<String>::new());
        within(60 * S, "a leader by 90 s", || {
            leaders(&c, &c.all()).len() == 1
        })
        .await?;
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn mismatched_expect_does_not_bootstrap() -> Result {
    let logs = capture::Logs::default();
    let mut sim = sim(60);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            host_hcl: vec![String::new(), String::new(), "bootstrap_expect = 2".into()],
            ..expecting(3, 3)
        },
    );
    sim.client("test", async move {
        c.started().await?;
        wait_until("three members", || alive(&c, 1) == 3).await?;
        until(40 * S).await;
        assert!(leaderless(&c, &c.all()));
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    assert!(count(&logs, CONFLICT) > 0);
    assert_eq!(count(&logs, FOUND), 0);
    Ok(())
}

// req: RFT-004
#[test]
fn restart_with_data_skips_bootstrap() {
    let logs = capture::Logs::default();
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &expecting(3, 3));
    let (h, l) = (c.clone(), logs.clone());
    sim.client("test", async move {
        h.started().await?;
        h.wait_leader(&h.all()).await?;
        let before = peers(1).await;
        let seen = count(&l, RAFT_DATA);
        for i in h.all() {
            h.restart_node(i);
        }
        wait_until("every host restarted", || {
            h.all().iter().all(|i| h.starts(*i) == 2)
        })
        .await?;
        h.wait_leader(&h.all()).await?;
        assert_eq!(count(&l, RAFT_DATA), seen + 3);
        for i in h.all() {
            assert_eq!(peers(i).await, before, "s{i}");
        }
        Ok(())
    });
    tracing::subscriber::with_default(logs, || c.run(&mut sim));
}

// req: RFT-004
#[test]
fn server_joining_a_running_cluster_does_not_bootstrap() -> Result {
    let logs = capture::Logs::default();
    let mut sim = sim(90);
    let opts = NodeOpts {
        start_after: vec![Duration::ZERO, Duration::ZERO, Duration::ZERO, 20 * S],
        ..expecting(3, 3)
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    let l = logs.clone();
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        // The first three may have logged it while forming the cluster.
        until(19 * S).await;
        let seen = count(&l, EXISTING);
        let id = node_uuid(4).as_u128();
        let s = c.server(leader).unwrap();
        within(60 * S, "s4 is a learner", || {
            let m = s.metrics();
            let m = m.borrow();
            let members = m.membership_config.membership();
            members.learner_ids().any(|i| i == id)
        })
        .await?;
        assert_eq!(count(&l, EXISTING), seen + 1);
        assert!(!s.peers().contains(&ip_addr(4)));
        // server.md §3: it joins as a non-voter and is promoted (§9.5).
        within(30 * S, "s4 is a voter", || s.peers().contains(&ip_addr(4))).await?;
        assert_eq!(s.peers().len(), 4);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || sim.run())
}

/// Two unsu servers expecting 2, s2 starting 5 s late, and `b1`, a valid unsu server with the
/// `bootstrap` tag that joins first and then does `then`.
fn with_bootstrap_member(sim: &mut turmoil::Sim<'_>, then: Then) -> Cluster {
    let opts = NodeOpts {
        start_after: vec![Duration::ZERO, 5 * S, 30 * S],
        // An added s3 has no `bootstrap_expect`: it never bootstraps by itself.
        host_hcl: vec![String::new(), String::new(), "bootstrap_expect = 0".into()],
        ..expecting(2, 2)
    };
    let c = Cluster::start_nodes(sim, &opts);
    // The fixture server has the `bootstrap` tag; `unsu` makes it a valid unsu server.
    let tags = server_tags(50, |t| {
        t.insert("unsu".into(), "0.1.0".into());
    });
    member(sim, "b1", 50, tags, then);
    if matches!(then, Then::Leave(_)) {
        c.add_node(sim, &opts);
    }
    c
}

// req: RFT-004
#[test]
fn bootstrap_member_disables_expect() -> Result {
    let logs = capture::Logs::default();
    let mut sim = sim(60);
    // b1 answers `Status.Peers` with `[]`: counted, it would let s1 and s2 bootstrap.
    let c = with_bootstrap_member(&mut sim, Then::Serve(Duration::ZERO));
    sim.client("test", async move {
        c.started().await?;
        wait_until("three members", || alive(&c, 1) == 3 && alive(&c, 2) == 3).await?;
        until(30 * S).await;
        assert!(leaderless(&c, &c.all()));
        assert_eq!(peers(1).await, Vec::<String>::new());
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    assert!(count(&logs, BOOTSTRAP_MEMBER) >= 2);
    assert_eq!(count(&logs, FOUND), 0);
    Ok(())
}

// req: RFT-004
#[test]
fn expect_disabled_skips_only_that_attempt() -> Result {
    let mut sim = sim(90);
    // b1 leaves at 20 s; s3, which never bootstraps by itself, joins at 30 s.
    let c = with_bootstrap_member(&mut sim, Then::Leave(20 * S));
    sim.client("test", async move {
        wait_until("three members", || alive(&c, 1) == 3 && alive(&c, 2) == 3).await?;
        until(29 * S).await;
        assert!(leaderless(&c, &[1, 2]));
        within(30 * S, "a leader", || leaders(&c, &[1, 2, 3]).len() == 1).await?;
        let voters = c.server(1).unwrap().peers();
        assert_eq!(voters.len(), 3, "{voters:?}");
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn a_server_of_a_group_that_leaves_does_not_stop_expect() -> Result {
    grouped_member_goes(Then::Leave(30 * S), false)
}

// req: RFT-004
#[test]
fn a_server_of_a_group_that_reports_no_peers_only_holds_expect_up() -> Result {
    grouped_member_goes(Then::Crafted(0, Duration::ZERO), false)?;
    grouped_member_goes(Then::Crafted(0, Duration::ZERO), true)
}

/// Three servers that expect 3, beside a member with a group tag that goes at 30 s: it leaves, or
/// it is cut off. `bootstrap`: with that tag too.
fn grouped_member_goes(then: Then, bootstrap: bool) -> Result {
    // ruling: M4d-Q97 (amended): a stale entry of an old server is enough to see the tag once.
    let logs = capture::Logs::default();
    let mut sim = sim(120);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            // The old server is in the pool that the others join.
            start_after: vec![Duration::ZERO, 5 * S, 5 * S],
            ..expecting(3, 3)
        },
    );
    member(&mut sim, "old", 50, old_tags(bootstrap), then);
    let l = logs.clone();
    sim.client("test", async move {
        wait_until("four members", || {
            c.all().iter().all(|i| alive(&c, *i) == 4)
        })
        .await?;
        until(29 * S).await;
        assert!(leaderless(&c, &c.all()));
        assert_eq!((count(&l, FOUND), count(&l, EXISTING)), (0, 0));
        if !matches!(then, Then::Leave(_)) {
            for i in c.all() {
                turmoil::partition("old", host(i));
            }
        }
        // No join follows.
        within(60 * S, "a leader", || leaders(&c, &c.all()).len() == 1).await?;
        assert_eq!(c.server(1).unwrap().peers().len(), 3);
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    // Once on each server, though they try every second.
    assert_eq!(count(&logs, GROUPED), 3);
    let warned = if bootstrap { 3 } else { 0 };
    assert_eq!(count(&logs, BOOTSTRAP_MEMBER), warned);
    Ok(())
}

// req: RFT-004
#[test]
fn a_failed_peers_sweep_is_tried_again_on_the_timer() -> Result {
    let logs = capture::Logs::default();
    let mut sim = sim(90);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            start_after: vec![Duration::ZERO, 5 * S],
            hcl: "retry_interval = \"10s\"".into(),
            ..expecting(2, 3)
        },
    );
    // A third unsu server whose RPC port answers only from 40 s on: the sweeps the joins start
    // fail by then, and no join follows.
    let tags = server_tags(50, |t| {
        t.remove("bootstrap");
        t.insert("unsu".into(), "0.1.0".into());
        t.insert("expect".into(), "3".into());
    });
    member(&mut sim, "x1", 50, tags, Then::Serve(40 * S));
    let l = logs.clone();
    sim.client("test", async move {
        wait_until("three members", || alive(&c, 1) == 3 && alive(&c, 2) == 3).await?;
        until(39 * S).await;
        assert!(leaderless(&c, &[1, 2]));
        assert!(count(&l, "no Status.Peers answer") > 0);
        within(30 * S, "a leader", || leaders(&c, &[1, 2]).len() == 1).await?;
        assert_eq!(c.server(1).unwrap().peers().len(), 3);
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    assert!(count(&logs, FOUND) > 0);
    Ok(())
}

// req: RFT-004
#[test]
fn a_huge_peers_answer_is_refused() -> Result {
    let logs = capture::Logs::default();
    let mut sim = sim(90);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            start_after: vec![Duration::ZERO, 5 * S],
            hcl: "retry_interval = \"10s\"".into(),
            ..expecting(2, 3)
        },
    );
    // ruling: M4d-Q47: a crafted third server answers `Status.Peers` with 1 Mi empty strings;
    // decoded, that list is not empty and would end bootstrap mode.
    let tags = server_tags(50, |t| {
        t.remove("bootstrap");
        t.insert("unsu".into(), "0.1.0".into());
        t.insert("expect".into(), "3".into());
    });
    member(&mut sim, "x1", 50, tags, Then::Crafted(1 << 20, 40 * S));
    let l = logs.clone();
    sim.client("test", async move {
        wait_until("three members", || alive(&c, 1) == 3 && alive(&c, 2) == 3).await?;
        until(39 * S).await;
        assert!(leaderless(&c, &[1, 2]));
        assert!(count(&l, "no Status.Peers answer") > 0);
        within(30 * S, "a leader", || leaders(&c, &[1, 2]).len() == 1).await?;
        assert_eq!(c.server(1).unwrap().peers().len(), 3);
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    assert_eq!(count(&logs, EXISTING), 0);
    assert!(count(&logs, FOUND) > 0);
    Ok(())
}

// req: RFT-004
#[test]
fn reported_peers_end_bootstrap_mode() -> Result {
    let logs = capture::Logs::default();
    let mut sim = sim(90);
    let opts = NodeOpts {
        // A server that never bootstraps by itself joins once x1 reports no peers any more.
        start_after: vec![Duration::ZERO, 5 * S, 45 * S],
        host_hcl: vec![String::new(), String::new(), "bootstrap_expect = 0".into()],
        ..expecting(2, 3)
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    let tags = server_tags(50, |t| {
        t.remove("bootstrap");
        t.insert("unsu".into(), "0.1.0".into());
        t.insert("expect".into(), "3".into());
    });
    member(&mut sim, "x1", 50, tags, Then::Crafted(1, 40 * S));
    let l = logs.clone();
    sim.client("test", async move {
        wait_until("both", || count(&l, EXISTING) == 2).await?;
        wait_until("s3", || alive(&c, 1) == 4 && alive(&c, 2) == 4).await?;
        // For good.
        until(80 * S).await;
        assert!(leaderless(&c, &c.all()));
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    assert_eq!(count(&logs, FOUND), 0);
    Ok(())
}

/// The tags of a server of another group, with the `bootstrap` tag or without.
fn old_tags(bootstrap: bool) -> BTreeMap<String, String> {
    server_tags(50, |t| {
        if !bootstrap {
            t.remove("bootstrap");
        }
        t.insert("unsu".into(), "0.1.0".into());
        t.insert("unsu_group".into(), "a1".repeat(16));
    })
}

/// Three fresh servers that expect 3 beside the last server of a cluster without a leader, which
/// fails at 30 s.
fn beside_an_old_server(bootstrap: bool) -> Result {
    let logs = capture::Logs::default();
    let mut sim = sim(120);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            start_after: vec![Duration::ZERO, 5 * S, 5 * S],
            ..expecting(3, 3)
        },
    );
    let old = Then::Crafted(1, 1000 * S);
    member(&mut sim, "old", 50, old_tags(bootstrap), old);
    let l = logs.clone();
    sim.client("test", async move {
        wait_until("four members", || {
            c.all().iter().all(|i| alive(&c, *i) == 4)
        })
        .await?;
        until(30 * S).await;
        for i in c.all() {
            turmoil::partition("old", host(i));
        }
        wait_until("the failure", || c.all().iter().all(|i| alive(&c, *i) == 3)).await?;
        until(110 * S).await;
        assert!(leaderless(&c, &c.all()));
        assert_eq!((count(&l, FOUND), count(&l, EXISTING)), (0, 3));
        Ok(())
    });
    tracing::subscriber::with_default(logs, || sim.run())
}

// req: RFT-004
#[test]
fn fresh_servers_form_no_group_once_the_old_one_is_gone() -> Result {
    // ruling: M4d-Q97 (amended): the last server of a cluster without a leader still reports its
    // Raft peers, and that ends bootstrap mode for good, its tags notwithstanding.
    beside_an_old_server(false)?;
    beside_an_old_server(true)
}

// req: RFT-004
#[test]
fn an_old_server_is_asked_before_the_expected_number_is_there() -> Result {
    // ruling: M4d-Q97 (amended).
    let logs = capture::Logs::default();
    let mut sim = sim(60);
    let _c = Cluster::start_nodes(&mut sim, &expecting(1, 3));
    let old = Then::Crafted(1, 1000 * S);
    member(&mut sim, "old", 50, old_tags(false), old);
    let l = logs.clone();
    sim.client("test", async move {
        wait_until("the question", || count(&l, EXISTING) == 1).await
    });
    tracing::subscriber::with_default(logs, || sim.run())
}

// req: RFT-004
#[test]
fn expect_1_is_bootstrap() -> Result {
    let dir = tempfile::tempdir()?;
    let opts = NodeOptions::from_config(
        config(dir.path(), "", "bootstrap_expect = 1"),
        &SeqIdGen::default(),
    )?;
    assert_eq!(opts.server.bootstrap, Bootstrap::Single);

    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &expecting(1, 1));
    sim.client("test", async move {
        c.started().await?;
        assert_eq!(c.wait_leader(&[1]).await?, 1);
        assert_eq!(peers(1).await, [ip_addr(1)]);
        Ok(())
    });
    sim.run()
}

/// Two unsu servers expecting 3, and `name` with `tags` as the third member: it must not count.
fn third_does_not_count(name: &'static str, tags: BTreeMap<String, String>) -> Result {
    let logs = capture::Logs::default();
    let mut sim = sim(60);
    // The member joins first, so the join of s2 makes both servers try with it listed.
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            start_after: vec![Duration::ZERO, 5 * S],
            ..expecting(2, 3)
        },
    );
    member(&mut sim, name, 50, tags, Then::Stay);
    sim.client("test", async move {
        c.started().await?;
        wait_until("three members", || alive(&c, 1) == 3 && alive(&c, 2) == 3).await?;
        until(30 * S).await;
        assert!(leaderless(&c, &c.all()));
        assert_eq!(peers(1).await, Vec::<String>::new());
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    // Counted, the member would be asked for its peers and never answer.
    assert_eq!(count(&logs, "Status.Peers"), 0);
    assert_eq!(count(&logs, FOUND), 0);
    Ok(())
}

// req: WIRE-005
#[test]
fn go_servers_do_not_count_toward_expect() -> Result {
    third_does_not_count(
        "g1",
        server_tags(50, |t| {
            t.remove("bootstrap");
            t.insert("expect".into(), "3".into());
        }),
    )
}

// req: RFT-004
#[test]
fn malformed_expect_is_not_counted() -> Result {
    third_does_not_count(
        "m1",
        server_tags(50, |t| {
            t.remove("bootstrap");
            t.insert("unsu".into(), "0.1.0".into());
            t.insert("expect".into(), "x".into());
        }),
    )
}
