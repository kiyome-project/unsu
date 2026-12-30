//! The member reconciler and the Raft membership: the leader registers the LAN
//! members with `serfHealth`, marks failed ones critical, deregisters left and reaped ones,
//! repairs lost events every 60 s, and adds new unsu servers as non-voters (`server.md` §5;
//! rulings M4d-Q10, Q19 to Q21, Q23, Q34, Q36).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use kiyome_gossip::{MemberStatus, Pool, TurmoilTransport};
use kiyome_rpc::CallError;
use serde_json::Value;
use support::{
    Cluster, NodeOpts, Result, SERF_LAN, addr, capture, enc, env, heal, host, ip_addr, isolate,
    node_uuid, rpc, sim, snapshot_call, snapshot_header, transfer_leader, wait_until, within,
};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;
use tracing::Level;
use unsu_server::{GossipEvent, MemberView, gossip_options};
use unsu_state::KvRead as _;
use unsu_structs::{
    DCSpecificRequest, DeregisterRequest, DirEntry, HealthCheck, KVSRequest, NodeService,
    RaftConfigurationResponse, RaftRemovePeerRequest, RaftServer, RegisterRequest, Session,
    SessionRequest,
};

/// `GET /v1/agent/members` of a 2.1.1 client and server, LAN pool (`gossip.md` §4).
const CLIENT_TAGS: &str =
    include_str!("../../../fixtures/wire/gossip/consul-2.1.1-lan-client-tags.json");
const SERVER_TAGS: &str =
    include_str!("../../../fixtures/wire/gossip/consul-2.1.1-lan-server-tags.json");
/// The catalog of a 2.1.1 cluster (`snapshot.md`): a server's `consul` service and the
/// `serfHealth` checks the leader wrote (`server.md` §5.1).
const ORACLE: &str = include_str!("../../../fixtures/snapshot/consul-2.1.1/oracle.json");
/// The WIRE-005 reason (ruling M4d-Q10).
const GO_REFUSED: &str = "not adding Consul (Go) server g1: unsu servers run openraft on type byte 0x55 and cannot share a Raft group with Go servers (WIRE-005)";
/// unsu text (ruling M4d-Q97).
const OTHER_GROUP: &str = "server belongs to another Raft group, not adding it";
const MINUTE: Duration = Duration::from_secs(60);

fn three() -> NodeOpts {
    NodeOpts {
        n: 3,
        ..NodeOpts::default()
    }
}

/// Waits for an established leader whose first reconcile ran, and returns it.
async fn established(c: &Cluster, among: &[usize]) -> Result<usize> {
    let l = c.wait_leader(among).await?;
    wait_until("the first reconcile", || {
        c.node(l).is_some_and(|n| n.reconciles() > 0)
    })
    .await?;
    Ok(l)
}

/// Waits until leader `l` starts its next reconcile tick, and for that reconcile.
async fn next_tick(c: &Cluster, l: usize) -> Result {
    let n = c.node(l).unwrap();
    let seen = n.reconciles();
    within(MINUTE + Duration::from_secs(1), "the next tick", || {
        n.reconciles() > seen
    })
    .await
}

/// The fixture's `member.Tags` with node ID `id`.
fn tags(fixture: &str, id: uuid::Uuid) -> BTreeMap<String, String> {
    let v: Value = serde_json::from_str(fixture).unwrap();
    let mut t: BTreeMap<String, String> =
        serde_json::from_value(v["member"]["Tags"].clone()).unwrap();
    t.insert("id".into(), id.to_string());
    t
}

/// The version part of a fixture's `build` tag.
fn build_version(fixture: &str) -> String {
    let t = tags(fixture, uuid::Uuid::nil());
    t["build"].split(':').next().unwrap().to_owned()
}

/// A member that is only a LAN pool on host `name`, with a fixture's tags: a client agent,
/// or a Go server.
struct Agent {
    name: &'static str,
    join: watch::Sender<bool>,
    joined: watch::Receiver<bool>,
    leave: watch::Sender<bool>,
}

impl Agent {
    /// Node ID `node_uuid(id)`; joins servers 1 to `servers` once [`Agent::join`] is called,
    /// and leaves gracefully once [`Agent::leave`] is.
    fn start(
        sim: &mut turmoil::Sim<'_>,
        (name, id): (&'static str, usize),
        fixture: &'static str,
        servers: usize,
    ) -> Self {
        let (join, join_rx) = watch::channel(false);
        let (joined_tx, joined) = watch::channel(false);
        let (leave, leave_rx) = watch::channel(false);
        let joined_tx = std::sync::Arc::new(joined_tx);
        sim.host(name, move || {
            let (mut join, mut leave, joined) =
                (join_rx.clone(), leave_rx.clone(), joined_tx.clone());
            async move {
                let ip = turmoil::lookup(name);
                let dir = tempfile::tempdir()?;
                let (rng, id) = (id, node_uuid(id));
                let cfg = support::config(
                    dir.path(),
                    "",
                    &format!("node_name = \"{name}\"\nbind_addr = \"{ip}\"\n"),
                );
                let mut lan = gossip_options(&cfg, id, ip)?.lan;
                lan.serf.tags = tags(fixture, id);
                (lan.snapshot_path, lan.keyring_path) = (None, None);
                let (pool, _events) = Pool::start(
                    TurmoilTransport,
                    turmoil::net::UdpSocket::bind(("0.0.0.0", SERF_LAN)).await?,
                    turmoil::net::TcpListener::bind(("0.0.0.0", SERF_LAN)).await?,
                    lan,
                    env(rng),
                    CancellationToken::new(),
                )
                .await?;
                join.wait_for(|j| *j).await?;
                let to: Vec<String> = (1..=servers)
                    .map(|i| format!("{}:{SERF_LAN}", turmoil::lookup(host(i))))
                    .collect();
                while pool.join(&to).await.is_err() {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                joined.send_replace(true);
                leave.wait_for(|l| *l).await?;
                pool.leave().await?;
                std::future::pending::<()>().await;
                Ok(())
            }
        });
        Self {
            name,
            join,
            joined,
            leave,
        }
    }

    async fn join(&mut self) -> Result {
        self.join.send_replace(true);
        self.joined.wait_for(|j| *j).await?;
        Ok(())
    }

    fn leave(&self) {
        self.leave.send_replace(true);
    }

    fn ip(&self) -> String {
        turmoil::lookup(self.name).to_string()
    }
}

/// Host `i`'s committed catalog.
fn state(c: &Cluster, i: usize) -> unsu_state::Snapshot {
    c.server(i).unwrap().reader().snapshot()
}

fn serf_health(c: &Cluster, i: usize, node: &str) -> Option<HealthCheck> {
    let s = state(c, i);
    let check = s.node_checks(node).find(|c| c.check_id == "serfHealth"); // server.md §10
    check.map(|c| (**c).clone())
}

/// `Operator.RaftGetConfiguration` on host `i`.
async fn raft_servers(i: usize) -> Vec<RaftServer> {
    let body = rpc(
        &addr(i),
        "Operator.RaftGetConfiguration",
        &enc(&DCSpecificRequest::default()),
    )
    .await
    .unwrap();
    let r: RaftConfigurationResponse = kiyome_codec::from_slice(&body).unwrap();
    r.servers.unwrap_or_default()
}

/// A starting cluster of three and a client `c1` that joined once a leader reconciled, which
/// has registered it; returns the leader.
async fn with_c1(c: &Cluster, c1: &mut Agent) -> Result<usize> {
    c.started().await?;
    let l = established(c, &c.all()).await?;
    c1.join().await?;
    within(Duration::from_secs(5), "c1 is registered", || {
        serf_health(c, l, "c1").is_some()
    })
    .await?;
    Ok(l)
}

// req: WIRE-001
#[test]
fn reconciler_registers_a_joined_member_with_serf_health() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        let s = state(&c, l);
        let node = s.node("c1").unwrap();
        assert_eq!(node.address, c1.ip());
        let meta = node.meta.clone().unwrap();
        assert_eq!(meta.len(), 1);
        assert_eq!(meta["consul-version"], build_version(CLIENT_TAGS)); // server.md §5.1
        let check = serf_health(&c, l, "c1").unwrap();
        // The client's check as a 2.1.1 leader wrote it.
        let oracle: Value = serde_json::from_str(ORACLE)?;
        let want = oracle["/v1/health/state/any"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["CheckID"] == "serfHealth" && c["Node"] == "client-1")
            .unwrap();
        for (field, got) in [
            ("Name", &check.name),
            ("Status", &check.status),
            ("Output", &check.output),
            ("Notes", &check.notes),
            ("ServiceID", &check.service_id),
        ] {
            assert_eq!(want[field], got.as_str(), "{field}");
        }
        Ok(())
    });
    sim.run()
}

// req: WIRE-001, RFT-004
#[test]
fn server_member_is_registered_with_the_consul_service() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        within(Duration::from_secs(5), "s2's consul service", || {
            state(&c, l).node_service("s2", "consul").is_some()
        })
        .await?;
        let s = state(&c, l);
        let svc = s.node_service("s2", "consul").unwrap();
        // server.md §5.1 (obs, cluster M): the 2.1.1 server's own service.
        let oracle: Value = serde_json::from_str(ORACLE)?;
        let want = &oracle["/v1/catalog/node/server-1"]["Services"]["consul"];
        assert_eq!(svc.port, want["Port"].as_i64().unwrap());
        let w = svc.weights.as_deref().unwrap();
        assert_eq!(
            (w.passing, w.warning),
            (
                want["Weights"]["Passing"].as_i64().unwrap(),
                want["Weights"]["Warning"].as_i64().unwrap()
            )
        );
        let meta: BTreeMap<String, String> = serde_json::from_value(want["Meta"].clone()).unwrap();
        let got: BTreeMap<String, String> = svc.meta.clone().unwrap().into_iter().collect();
        assert_eq!(got, meta);
        assert!(svc.tags.is_none() && svc.address.is_empty());
        // ruling: M8-Q29: as its own agent writes the node of a Consul server.
        let want = &oracle["/v1/catalog/node/server-1"]["Node"];
        let node = s.node("s2").unwrap();
        let meta: BTreeMap<String, String> = serde_json::from_value(want["Meta"].clone()).unwrap();
        let got: BTreeMap<String, String> = node.meta.clone().unwrap().into_iter().collect();
        assert_eq!(got, meta);
        let tagged = node.tagged_addresses.clone().unwrap();
        assert!(tagged.values().all(|a| *a == node.address));
        let names: BTreeSet<String> = tagged.into_keys().collect();
        let want = want["TaggedAddresses"].as_object().unwrap();
        assert_eq!(names, want.keys().cloned().collect());
        Ok(())
    });
    sim.run()
}

// req: WIRE-001
#[test]
fn failed_member_turns_serf_health_critical() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        let web = enc(&RegisterRequest {
            node: "c1".into(),
            skip_node_update: true,
            service: Some(Box::new(NodeService {
                service: "web".into(),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        });
        rpc(&addr(l), "Catalog.Register", &web).await?;
        let create = enc(&SessionRequest {
            op: "create".into(),
            session: Session {
                node: "c1".into(),
                node_checks: Some(vec!["serfHealth".into()]),
                ..Session::default()
            },
            ..SessionRequest::default()
        });
        rpc(&addr(l), "Session.Apply", &create).await?;
        assert_eq!(state(&c, l).node_sessions("c1").count(), 1);
        isolate_agent("c1", 3);
        within(Duration::from_secs(10), "serfHealth critical", || {
            serf_health(&c, l, "c1").is_some_and(|h| h.status == "critical")
        })
        .await?;
        let check = serf_health(&c, l, "c1").unwrap();
        assert_eq!(check.output, "Agent not live or unreachable"); // server.md §5.2
        let s = state(&c, l);
        assert!(s.node_service("c1", "web").is_some());
        assert_eq!(s.node_sessions("c1").count(), 0); // server.md §6.4
        Ok(())
    });
    sim.run()
}

/// Cuts the agent `name` off from servers 1 to `n`.
fn isolate_agent(name: &str, n: usize) {
    for i in 1..=n {
        turmoil::partition(name, host(i));
    }
}

// req: WIRE-001, CAT-001
#[test]
fn renamed_agent_joins_while_its_old_name_is_failed() -> Result {
    // Its joins fail, and it tries again, until the servers drop the old name.
    let mut sim = sim(400);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    // server.md §5.6 (NI-A, case `m`): the same node ID, another name and address.
    let mut c2 = Agent::start(&mut sim, ("c2", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        // The agent is gone: nothing reaches it, the new one neither.
        isolate_agent("c1", 3);
        turmoil::partition("c1", "c2");
        within(Duration::from_secs(10), "serfHealth critical", || {
            serf_health(&c, l, "c1").is_some_and(|h| h.status == "critical")
        })
        .await?;
        c2.join().await?;
        let passing = || {
            let s = state(&c, l);
            s.node("c1").is_none()
                && s.node("c2")
                    .is_some_and(|n| n.id == node_uuid(101).to_string())
                && serf_health(&c, l, "c2").is_some_and(|h| h.status == "passing")
        };
        within(Duration::from_secs(5), "c2 in place of c1", passing).await?;
        for _ in 0..5 {
            next_tick(&c, l).await?;
            assert!(passing());
            let members = c.node(l).unwrap().membership().lan().members();
            let old = members.iter().find(|m| m.name == "c1").unwrap();
            assert_eq!(old.status, MemberStatus::Failed);
        }
        Ok(())
    });
    sim.run()
}

// req: WIRE-001, RFT-004, CAT-001
#[test]
fn rebuilt_node_is_in_the_catalog_under_its_new_id() {
    let mut sim = sim(200);
    let c = Cluster::start_nodes(&mut sim, &three());
    let cc = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        // Host 1 joins nobody: the pool would learn of it by the next push/pull only.
        let h = c.all().into_iter().find(|i| *i != l && *i > 1).unwrap();
        let name = host(h);
        within(Duration::from_secs(5), "the follower is registered", || {
            serf_health(&c, l, &name).is_some_and(|s| s.status == "passing")
        })
        .await?;
        // The join repairs it, not the full reconcile, which is a minute away now.
        next_tick(&c, l).await?;
        let ticks = c.node(l).unwrap().reconciles();
        let new = node_uuid(100 + h);
        // server.md §5.6 (`quick`): replaced at once, so the member never fails.
        c.replace_node(h, new);
        wait_until("the new server starts", || c.starts(h) == 2).await?;
        // ruling: M4d-Q92
        within(Duration::from_secs(10), "the new ID in the catalog", || {
            let members = c.node(l).unwrap().membership().lan().members();
            let m = members.iter().find(|m| m.name == name).unwrap();
            assert_eq!(m.status, MemberStatus::Alive);
            state(&c, l)
                .node(&name)
                .is_some_and(|n| n.id == new.to_string())
                && serf_health(&c, l, &name).is_some_and(|s| s.status == "passing")
        })
        .await?;
        assert_eq!(c.node(l).unwrap().reconciles(), ticks);
        // The new node's own registration.
        let sync = enc(&RegisterRequest {
            node: name.clone(),
            id: new.to_string(),
            address: turmoil::lookup(name.as_str()).to_string(),
            service: Some(Box::new(NodeService {
                service: "web".into(),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        });
        rpc(&addr(l), "Catalog.Register", &sync).await?;
        assert!(state(&c, l).node_service(&name, "web").is_some());
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-001
#[test]
fn left_member_is_deregistered() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        c1.leave();
        within(Duration::from_secs(5), "c1 is deregistered", || {
            state(&c, l).node("c1").is_none()
        })
        .await?;
        let s = state(&c, l);
        assert_eq!(s.node_services("c1").count(), 0);
        assert_eq!(s.node_checks("c1").count(), 0);
        Ok(())
    });
    sim.run()
}

// req: WIRE-001
#[test]
fn reaped_member_is_deregistered() -> Result {
    let mut sim = sim(150);
    let opts = NodeOpts {
        hcl: "reconnect_timeout = \"60s\"".into(),
        ..three()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        isolate_agent("c1", 3);
        within(Duration::from_secs(10), "c1 failed", || {
            serf_health(&c, l, "c1").is_some_and(|h| h.status == "critical")
        })
        .await?;
        // server.md §5.3 obs RP: the reconnect timeout, then the 15 s reap tick (gossip.md
        // §13.6).
        within(
            Duration::from_secs(60 + 15 + 5),
            "c1 is reaped and deregistered",
            || state(&c, l).node("c1").is_none(),
        )
        .await
    });
    sim.run()
}

// req: WIRE-001
#[test]
fn periodic_reconcile_restores_a_deleted_serf_health() -> Result {
    let mut sim = sim(150);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        next_tick(&c, l).await?;
        let delete = enc(&DeregisterRequest {
            node: "c1".into(),
            check_id: "serfHealth".into(),
            ..DeregisterRequest::default()
        });
        rpc(&addr(l), "Catalog.Deregister", &delete).await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(serf_health(&c, l, "c1").is_none());
        // server.md §5.5 R1: back at the next tick.
        within(
            MINUTE + Duration::from_secs(1),
            "serfHealth is back",
            || serf_health(&c, l, "c1").is_some_and(|h| h.status == "passing"),
        )
        .await
    });
    sim.run()
}

// req: WIRE-001
#[test]
fn catalog_node_without_a_member_is_reaped() -> Result {
    let mut sim = sim(150);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        next_tick(&c, l).await?;
        let ext = enc(&RegisterRequest {
            node: "ext1".into(),
            address: "192.0.2.9".into(),
            check: Some(Box::new(HealthCheck {
                check_id: "serfHealth".into(), // server.md §10
                status: "passing".into(),
                ..HealthCheck::default()
            })),
            ..RegisterRequest::default()
        });
        rpc(&addr(l), "Catalog.Register", &ext).await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(state(&c, l).node("ext1").is_some());
        // server.md §5.5 S3: deregistered at the next tick.
        next_tick(&c, l).await?;
        within(Duration::from_secs(1), "ext1 is reaped", || {
            state(&c, l).node("ext1").is_none()
        })
        .await
    });
    sim.run()
}

// req: WIRE-001, RFT-004
#[test]
fn new_leader_reconciles_at_once() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        next_tick(&c, l).await?;
        let delete = enc(&DeregisterRequest {
            node: "c1".into(),
            check_id: "serfHealth".into(),
            ..DeregisterRequest::default()
        });
        rpc(&addr(l), "Catalog.Deregister", &delete).await?;
        // ruling: M4c-Q139
        transfer_leader(l).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        let new = c.wait_leader(&others).await?;
        wait_until("the new leader establishes", || {
            c.node(new).unwrap().establishments() == 1
        })
        .await?;
        // server.md §5.5 R2
        within(Duration::from_secs(2), "serfHealth is back", || {
            serf_health(&c, new, "c1").is_some()
        })
        .await
    });
    sim.run()
}

// req: WIRE-001, ARC-7
#[test]
fn lagged_events_are_repaired_by_the_periodic_reconcile() -> Result {
    let mut sim = sim(180);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    let logs = capture::Logs::default();
    let l2 = logs.clone();
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        next_tick(&c, l).await?;
        c.node(l).unwrap().membership().drop_next_events(10);
        c1.join().await?;
        let joined = Instant::now();
        tokio::time::sleep_until(joined + Duration::from_secs(5)).await;
        assert!(state(&c, l).node("c1").is_none());
        tokio::time::sleep_until(joined + Duration::from_secs(55)).await;
        assert!(state(&c, l).node("c1").is_none());
        assert!(
            l2.lines()
                .iter()
                .any(|l| l.contains("gossip event subscribers lagged"))
        );
        next_tick(&c, l).await?;
        within(Duration::from_secs(1), "c1 is registered", || {
            serf_health(&c, l, "c1").is_some()
        })
        .await
    });
    tracing::subscriber::with_default(logs, || sim.run())
}

// req: WIRE-001, ARC-7
#[test]
fn subscriber_lag_is_counted_and_logged() -> Result {
    let mut sim = sim(30);
    let c = Cluster::start_nodes(
        &mut sim,
        &NodeOpts {
            n: 1,
            ..NodeOpts::default()
        },
    );
    let logs = capture::Logs::default();
    sim.client("test", async move {
        c.started().await?;
        established(&c, &[1]).await?;
        let n = c.node(1).unwrap();
        let mut rx = n.membership().subscribe();
        let own = MemberView::from(&n.membership().lan().local_member());
        for _ in 0..300 {
            n.membership().inject(GossipEvent::Update(own.clone()));
        }
        // ruling: M4d-Q15: 300 events into a buffer of 256.
        assert!(matches!(rx.recv().await, Err(RecvError::Lagged(44))));
        // The reconciler still runs: a member injected now is registered.
        let mut x = own.clone();
        x.name = "x1".into();
        x.tags = tags(CLIENT_TAGS, node_uuid(200));
        n.membership().inject(GossipEvent::Join(x));
        within(Duration::from_secs(5), "x1 is registered", || {
            state(&c, 1).node("x1").is_some()
        })
        .await?;
        assert!(n.leader_tasks().contains(&"reconciler"));
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    let lagged: Vec<String> = logs
        .lines()
        .into_iter()
        .filter(|l| l.contains("member events lost"))
        .collect();
    assert_eq!(lagged.len(), 1, "{lagged:?}");
    // The reconciler had not read the new-leader user event yet: 301 events into 256.
    assert!(lagged[0].ends_with("lagged=45"), "{lagged:?}");
    Ok(())
}

// req: RFT-004
#[test]
fn joined_server_is_added_as_a_non_voter() -> Result {
    let mut sim = sim(120);
    let c = Cluster::start_nodes(&mut sim, &three());
    c.add_node(&mut sim, &three());
    sim.client("test", async move {
        let l = established(&c, &[1, 2, 3]).await?;
        wait_until("s4 starts", || c.starts(4) == 1).await?;
        let s4 = node_uuid(4).to_string();
        let end = Instant::now() + Duration::from_secs(10);
        let entry = loop {
            if let Some(s) = raft_servers(l).await.into_iter().find(|s| s.id == s4) {
                break s;
            }
            assert!(Instant::now() < end, "s4 is not in the configuration");
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert!(!entry.voter);
        // ruling: M4d-Q56: then promoted, once healthy, stable and caught up.
        let end = end + Duration::from_secs(30);
        while !raft_servers(l).await.iter().any(|s| s.id == s4 && s.voter) {
            assert!(Instant::now() < end, "s4 is not promoted");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    });
    sim.run()
}

// req: WIRE-005
#[test]
fn go_server_is_not_added_with_the_wire005_reason() -> Result {
    let mut sim = sim(180);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut g1 = Agent::start(&mut sim, ("g1", 102), SERVER_TAGS, 3);
    let logs = capture::Logs::default();
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        g1.join().await?;
        tokio::time::sleep(Duration::from_secs(121)).await;
        let servers = raft_servers(l).await;
        assert_eq!(servers.len(), 3, "{servers:?}");
        assert!(state(&c, l).node("g1").is_none());
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    let n = logs
        .lines()
        .iter()
        .filter(|l| l.contains(GO_REFUSED))
        .count();
    assert_eq!(n, 1, "{:?}", logs.lines());
    Ok(())
}

// req: RFT-004
#[test]
fn second_bootstrap_server_is_refused() -> Result {
    // ruling: M4d-Q97: each founded a group, and the group is checked before the `bootstrap` tag.
    let mut sim = sim(60);
    let one = NodeOpts {
        n: 1,
        host_hcl: vec![String::new(), "bootstrap = true".into()],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &one);
    c.add_node(&mut sim, &one);
    let logs = capture::Logs::default();
    sim.client("test", async move {
        c.started().await?;
        wait_until("s2 starts", || c.starts(2) == 1).await?;
        wait_until("s1 lists s2", || {
            c.node(1)
                .unwrap()
                .membership()
                .lan()
                .members()
                .iter()
                .any(|m| m.name == "s2" && m.status == MemberStatus::Alive)
        })
        .await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        let servers = raft_servers(1).await;
        assert_eq!(servers.len(), 1, "{servers:?}");
        assert_eq!(servers[0].id, node_uuid(1).to_string());
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    assert!(logs.lines().iter().any(|l| l.contains(OTHER_GROUP)));
    Ok(())
}

fn remove(id: &str) -> Vec<u8> {
    enc(&RaftRemovePeerRequest {
        id: id.into(),
        ..RaftRemovePeerRequest::default()
    })
}

// req: RFT-004
#[test]
fn removed_live_server_is_re_added_on_reconcile() -> Result {
    let mut sim = sim(150);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        let f = c.all().into_iter().find(|i| *i != l).unwrap();
        let id = node_uuid(f).to_string();
        rpc(&addr(l), "Operator.RaftRemovePeerByID", &remove(&id)).await?;
        assert!(!raft_servers(l).await.iter().any(|s| s.id == id));
        // rpc.md §9.17 p, ruling M4c-Q98: back as a non-voter at the next tick.
        let end = Instant::now() + MINUTE + Duration::from_secs(1);
        loop {
            if let Some(s) = raft_servers(l).await.into_iter().find(|s| s.id == id) {
                assert!(!s.voter);
                break;
            }
            assert!(Instant::now() < end, "s{f} is not back");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // server.md §9.5: promoted after the stabilisation time (10 s) and a tick (10 s).
        let end = Instant::now() + Duration::from_secs(25);
        while !raft_servers(l).await.iter().any(|s| s.id == id && s.voter) {
            assert!(Instant::now() < end, "s{f} is not promoted");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn left_server_is_removed_from_raft() -> Result {
    let mut sim = sim(60);
    let c = Cluster::start_nodes(&mut sim, &three());
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        let f = c.all().into_iter().find(|i| *i != l).unwrap();
        within(Duration::from_secs(5), "the follower is registered", || {
            state(&c, l).node(&host(f)).is_some()
        })
        .await?;
        let c2 = c.clone();
        let leaving = tokio::spawn(async move { c2.shutdown_node(f, true).await.unwrap() });
        // server.md §5.3 LV1
        within(Duration::from_secs(5), "removed and deregistered", || {
            let config = c
                .server(l)
                .unwrap()
                .metrics()
                .borrow()
                .membership_config
                .clone();
            let voters = config.membership();
            voters.voter_ids().count() == 2
                && voters.get_node(&node_uuid(f).as_u128()).is_none()
                && state(&c, l).node(&host(f)).is_none()
        })
        .await?;
        leaving.await?;
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn remove_peer_not_found_confirms_leadership() -> Result {
    let mut sim = sim(120);
    let opts = NodeOpts {
        start_after: vec![Duration::ZERO; 3]
            .into_iter()
            .chain([Duration::from_secs(20)])
            .collect(),
        ..three()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    sim.client("test", async move {
        c.started().await?;
        let old = established(&c, &[1, 2, 3]).await?;
        let others: Vec<usize> = (1..=4).filter(|i| *i != old).collect();
        isolate(old, &others);
        let new = established(&c, &others[..2]).await?;
        let s4 = node_uuid(4).as_u128();
        wait_until("s4 is a learner of the new leader", || {
            let s = c.server(new).unwrap();
            let m = s.metrics().borrow().membership_config.clone();
            m.membership().get_node(&s4).is_some()
        })
        .await?;
        // ruling: M4d-Q23: the deposed leader confirms before "not found"; it cannot, so the
        // call is held (rpc.md §9.3).
        let e = rpc(
            &addr(old),
            "Operator.RaftRemovePeerByID",
            &remove(&node_uuid(4).to_string()),
        )
        .await;
        match e {
            Err(CallError::Remote(e)) => assert_eq!(e, "No cluster leader"), // rpc.md §9.3
            other => panic!("{other:?}"),
        }
        heal(old, &others);
        Ok(())
    });
    sim.run()
}

// req: RFT-004
#[test]
fn membership_change_without_a_quorum_ends_at_the_propose_timeout() -> Result {
    let mut sim = sim(180);
    let opts = NodeOpts {
        performance: "raft_multiplier = 5\n  rpc_hold_timeout = \"1s\"".into(),
        ..three()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let logs = capture::Logs::default();
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        next_tick(&c, l).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        // It stays leader for 30 s, and nobody else calls an election for 15 s (ruling M8-Q27).
        isolate(l, &others);
        let n = c.node(l).unwrap();
        let mut x = MemberView::from(&n.membership().lan().local_member());
        x.name = "x1".into();
        x.addr = "192.0.2.99:8301".parse()?;
        x.tags.insert("id".into(), node_uuid(201).to_string());
        n.membership().inject(GossipEvent::Join(x));
        // The add ends at the propose timeout, and the reconciler goes on.
        tokio::time::sleep(Duration::from_secs(5)).await;
        heal(l, &others);
        next_tick(&c, l).await?;
        assert_eq!(n.establishments(), 1);
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || sim.run())?;
    let failed = logs.lines().into_iter().filter(|l| {
        l.contains("failed to reconcile member")
            && l.contains("member=\"x1\"")
            && l.contains("no commit within the propose timeout")
    });
    assert_eq!(failed.count(), 1, "{:?}", logs.lines());
    Ok(())
}

/// unsu texts (ruling M4d-Q124).
const ELSEWHERE: &str = "the Raft configuration has this server at another address";
const CORRECTED: &str = "corrected this server's address in the Raft configuration";
const HOUR: Duration = Duration::from_secs(3600);

/// The Raft addresses host `i` knows, by node ID.
fn raft_addrs(c: &Cluster, i: usize) -> BTreeMap<u128, String> {
    let m = c.server(i).unwrap().metrics();
    let m = m.borrow();
    let nodes = m.membership_config.membership().nodes();
    nodes.map(|(id, n)| (*id, n.addr.clone())).collect()
}

/// A write through each of `among`, tried until `limit`.
async fn writes_through(c: &Cluster, among: &[usize], limit: Duration) -> Result {
    let end = Instant::now() + limit;
    for i in among {
        let key = format!("through{i}");
        let write = support::kv_set(&key, b"v".to_vec());
        while let Err(e) = rpc(&addr(*i), "KVS.Apply", &write[1..]).await {
            assert!(Instant::now() < end, "through s{i}: {e}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let state = c.converged(among).await?;
    let mut keys = among.iter().map(|i| format!("through{i}"));
    assert!(keys.all(|k| state.kv_get(&k).0.is_some()));
    Ok(())
}

/// Three servers and a host 4 that waits for one of them; with `stray` a host 5 beside them that
/// founded a group of its own.
fn three_and_a_spare(sim: &mut turmoil::Sim<'_>, multiplier: u32, stray: bool) -> Cluster {
    let spare = "bootstrap = true";
    let opts = NodeOpts {
        performance: format!("raft_multiplier = {multiplier}"),
        start_after: vec![Duration::ZERO, Duration::ZERO, Duration::ZERO, HOUR],
        host_hcl: [vec![String::new(); 4], vec![spare.into()]].concat(),
        ..three()
    };
    let c = Cluster::start_nodes(sim, &opts);
    c.add_node(sim, &opts);
    if stray {
        c.add_node(sim, &opts);
    }
    c
}

fn a_leader_moves(multiplier: u32, stray: bool) {
    // ruling: M4d-Q124: it leads on, as nobody was elected meanwhile.
    let mut sim = sim(200);
    let c = three_and_a_spare(&mut sim, multiplier, stray);
    let (cc, logs) = (c.clone(), capture::Logs::default());
    sim.client("test", async move {
        let l = established(&c, &c.all()).await?;
        if stray {
            wait_until("the stray", || c.server(5).is_some()).await?;
            wait_until("the pool", || support::alive(&c, l) == 4).await?;
        }
        let followers: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
        writes_through(&c, &followers, Duration::ZERO).await?;
        c.move_node(l, 4, false);
        wait_until("the new start", || c.server(4).is_some()).await?;
        let now = [&followers[..], &[4]].concat();
        writes_through(&c, &now, Duration::from_secs(5)).await?;
        for i in now {
            assert_eq!(raft_addrs(&c, i)[&node_uuid(l).as_u128()], ip_addr(4));
            assert_eq!(raft_addrs(&c, i).len(), 3);
        }
        Ok(())
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    assert_eq!(logs.count(Level::ERROR, ELSEWHERE), 1);
    assert_eq!(logs.count(Level::INFO, CORRECTED), 1);
    let lines = logs.lines();
    let line = lines.iter().find(|l| l.contains(ELSEWHERE)).unwrap();
    assert_eq!(line.matches(":8300").count(), 2, "{line}");
    assert!(line.contains("one at a time"), "{line}");
}

// req: RFT-004
#[test]
fn a_leader_at_a_new_address_is_reached_through_the_others() {
    a_leader_moves(1, false);
}

// req: RFT-004
#[test]
fn a_leader_at_a_new_address_is_reached_at_the_default_timings() {
    a_leader_moves(5, false);
}

// req: RFT-004
#[test]
fn a_leader_at_a_new_address_beside_a_stray_is_reached() {
    a_leader_moves(1, true);
}

fn a_follower_moves_and_is_elected(multiplier: u32) {
    // ruling: M4d-Q124: all are down, and the leader stays so. The third starts once the moved one
    // has asked for votes for many terms: nobody finds that one, so only it can be elected.
    let mut sim = sim(300);
    let c = three_and_a_spare(&mut sim, multiplier, false);
    let cc = c.clone();
    sim.client("test", async move {
        let l = established(&c, &c.all()).await?;
        let followers: Vec<_> = c.all().into_iter().filter(|i| *i != l).collect();
        let [moved, third] = followers[..] else {
            panic!("{followers:?}")
        };
        // With an entry that only the third has, the moved one could not be elected (`lib.rs`, "A
        // server at a new address").
        within(MINUTE, "the same log on all", || {
            let last = |i| c.server(i).unwrap().metrics().borrow().last_log_index;
            last(moved) == last(l) && last(third) == last(l)
        })
        .await?;
        c.crash(third);
        c.crash(l);
        c.move_node(moved, 4, false);
        wait_until("the new start", || c.server(4).is_some()).await?;
        tokio::time::sleep(20 * Duration::from_secs(multiplier.into())).await;
        c.restart(third);
        wait_until("the third", || c.server(third).is_some()).await?;
        writes_through(&c, &[third, 4], MINUTE).await?;
        assert_eq!(c.wait_leader(&[third, 4]).await?, 4);
        let id = node_uuid(moved).as_u128();
        assert_eq!(raft_addrs(&c, third)[&id], ip_addr(4));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004
#[test]
fn a_moved_follower_that_is_elected_is_reached_through_the_other() {
    a_follower_moves_and_is_elected(1);
}

// req: RFT-004
#[test]
fn a_moved_follower_that_is_elected_is_reached_at_the_default_timings() {
    a_follower_moves_and_is_elected(5);
}

fn a_lone_server_moves(multiplier: u32) {
    // ruling: M4d-Q124
    let mut sim = sim(300);
    let opts = NodeOpts {
        n: 1,
        performance: format!("raft_multiplier = {multiplier}"),
        start_after: vec![Duration::ZERO, HOUR, Duration::from_secs(60)],
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    c.add_node(&mut sim, &opts);
    let cc = c.clone();
    sim.client("test", async move {
        established(&c, &[1]).await?;
        c.move_node(1, 2, false);
        wait_until("the new start", || c.server(2).is_some()).await?;
        c.wait_leader(&[2]).await?;
        support::until(MINUTE).await;
        wait_until("the second server", || c.server(3).is_some()).await?;
        writes_through(&c, &[3, 2], Duration::from_secs(20)).await?;
        assert_eq!(raft_addrs(&c, 3)[&node_uuid(1).as_u128()], ip_addr(2));
        Ok(())
    });
    cc.run(&mut sim);
}

// req: RFT-004
#[test]
fn a_lone_server_at_a_new_address_takes_a_second_one() {
    a_lone_server_moves(1);
}

// req: RFT-004
#[test]
fn a_lone_server_at_a_new_address_takes_a_second_one_at_the_default_timings() {
    a_lone_server_moves(5);
}

// req: RFT-004
#[test]
fn a_leader_and_a_follower_that_swap_addresses_are_found_again() {
    // ruling: M4d-Q124: the follower's entry holds the leader's new address, and the follower
    // itself is at the leader's old one, until dead-server cleanup removes that entry.
    let mut sim = sim(300);
    let c = Cluster::start_nodes(&mut sim, &three());
    let (cc, logs) = (c.clone(), capture::Logs::default());
    sim.client("test", async move {
        let l = established(&c, &c.all()).await?;
        let other = 1 + l % 3;
        c.move_node(l, other, true);
        wait_until("both starts", || c.running().len() == 3).await?;
        within(4 * MINUTE, "both entries", || {
            c.all().iter().all(|i| {
                c.server(*i).is_some() && {
                    let addrs = raft_addrs(&c, *i);
                    addrs.get(&node_uuid(l).as_u128()) == Some(&ip_addr(other))
                        && addrs.get(&node_uuid(other).as_u128()) == Some(&ip_addr(l))
                }
            })
        })
        .await?;
        writes_through(&c, &c.all(), Duration::from_secs(20)).await
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    assert_eq!(logs.count(Level::ERROR, ELSEWHERE), 2);
    // Once per term, however many ticks it lasts, and only in its own words.
    let kept = "the Raft configuration keeps the old address of this server";
    assert_eq!(logs.count(Level::WARN, kept), 1);
    assert_eq!(logs.count(Level::WARN, "its node ID is this server's"), 0);
}

// req: RFT-004
#[test]
fn the_address_is_corrected_after_the_cleanup() {
    // ruling: M4d-Q124: the leader is at the address of a server that is dead, whose entry keeps
    // it from its own until dead-server cleanup removes that one.
    let mut sim = sim(300);
    let c = Cluster::start_nodes(&mut sim, &three());
    let (cc, logs) = (c.clone(), capture::Logs::default());
    sim.client("test", async move {
        let l = established(&c, &c.all()).await?;
        let dead = 1 + l % 3;
        c.move_node(l, dead, false);
        wait_until("the new start", || c.starts(dead) == 2).await?;
        let [me, gone] = [l, dead].map(|i| node_uuid(i).as_u128());
        within(4 * MINUTE, "the cleanup", || {
            !raft_addrs(&c, dead).contains_key(&gone)
        })
        .await?;
        assert_eq!(raft_addrs(&c, dead)[&me], ip_addr(l));
        // Not at the next run, 10 s later.
        within(Duration::from_secs(2), "the address", || {
            raft_addrs(&c, dead)[&me] == ip_addr(dead)
        })
        .await
    });
    tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
    // By the leader itself, not by another that added it again.
    assert_eq!(logs.count(Level::INFO, CORRECTED), 1);
}

/// Registers node `name` with a passing `serfHealth`, as the leader wrote it for a member, and
/// its locks ([`with_locks`]).
async fn as_a_member(l: usize, name: &str, id: String, address: String) -> Result {
    let node = enc(&RegisterRequest {
        node: name.into(),
        id,
        address,
        check: Some(Box::new(HealthCheck {
            check_id: "serfHealth".into(), // server.md §10
            status: "passing".into(),
            ..HealthCheck::default()
        })),
        ..RegisterRequest::default()
    });
    rpc(&addr(l), "Catalog.Register", &node).await?;
    with_locks(l, name).await
}

/// A session on node `name` for each behaviour, which holds the key `<name>/<behaviour>`.
async fn with_locks(l: usize, name: &str) -> Result {
    for behavior in ["release", "delete"] {
        let create = enc(&SessionRequest {
            op: "create".into(),
            session: Session {
                node: name.into(),
                behavior: behavior.into(),
                node_checks: Some(vec!["serfHealth".into()]),
                ..Session::default()
            },
            ..SessionRequest::default()
        });
        let id = rpc(&addr(l), "Session.Apply", &create).await?;
        let lock = enc(&KVSRequest {
            op: "lock".into(),
            dir_ent: DirEntry {
                key: format!("{name}/{behavior}"),
                session: kiyome_codec::from_slice(&id).unwrap(),
                ..DirEntry::default()
            },
            ..KVSRequest::default()
        });
        let locked = rpc(&addr(l), "KVS.Apply", &lock).await?;
        assert!(kiyome_codec::from_slice::<bool>(&locked).unwrap());
    }
    Ok(())
}

/// What host `i` has of [`as_a_member`]: whether the node is there, its sessions, and of its keys
/// how many there are and how many are held.
fn left_of(c: &Cluster, i: usize, name: &str) -> (bool, usize, usize, usize) {
    let s = state(c, i);
    let keys = ["release", "delete"].map(|b| s.kv_get(&format!("{name}/{b}")).0);
    let keys: Vec<_> = keys.into_iter().flatten().collect();
    (
        s.node(name).is_some(),
        s.node_sessions(name).count(),
        keys.len(),
        keys.iter().filter(|e| !e.session.is_empty()).count(),
    )
}

/// All of it, and what is left when the node was reaped (`server.md` §5.5 S3).
const WHOLE: (bool, usize, usize, usize) = (true, 2, 2, 2);
const REAPED: (bool, usize, usize, usize) = (false, 0, 1, 0);

/// `rpc.md` §6: `Op` 0 saves, 1 restores.
async fn save(l: usize) -> Result<Vec<u8>> {
    let header = snapshot_header(0, false, "dc1");
    let (reply, archive) = snapshot_call(&addr(l), &header, None, false).await?;
    assert_eq!(reply.error, "");
    Ok(archive)
}

/// When the restore was done.
async fn restore(l: usize, archive: &[u8]) -> Result<Instant> {
    let header = snapshot_header(1, false, "dc1");
    let (reply, _) = snapshot_call(&addr(l), &header, Some(archive), true).await?;
    assert_eq!(reply.error, "");
    Ok(Instant::now())
}

/// A leader, and the archive of a state in which `old` and `c1` were members. In the state itself
/// they are reaped, as nobody of that name has joined.
async fn with_an_archive(c: &Cluster, c1: &Agent) -> Result<(usize, Vec<u8>)> {
    c.started().await?;
    let l = established(c, &c.all()).await?;
    next_tick(c, l).await?;
    let id = |n| node_uuid(n).to_string();
    as_a_member(l, "old", id(100), "192.0.2.9".into()).await?;
    as_a_member(l, "c1", id(101), c1.ip()).await?;
    let archive = save(l).await?;
    next_tick(c, l).await?;
    for name in ["old", "c1"] {
        assert_eq!(left_of(c, l, name), REAPED, "{name}");
    }
    Ok((l, archive))
}

const SECOND: Duration = Duration::from_secs(1);

// req: WIRE-001, SNAP-001
#[test]
fn a_restore_gives_the_agents_time_to_join() -> Result {
    // ruling: M8-Q15
    let mut sim = sim(400);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let (l, archive) = with_an_archive(&c, &c1).await?;
        // Not at the running tick, which would come 30 s after the restore.
        tokio::time::sleep(30 * SECOND).await;
        let at = restore(l, &archive).await?;
        sleep_until(at + 40 * SECOND).await;
        for name in ["old", "c1"] {
            assert_eq!(left_of(&c, l, name), WHOLE, "{name}");
        }
        c1.join().await?;
        sleep_until(at + 59 * SECOND).await;
        assert_eq!(left_of(&c, l, "old"), WHOLE);
        sleep_until(at + 62 * SECOND).await;
        assert_eq!(left_of(&c, l, "old"), REAPED);
        assert_eq!(left_of(&c, l, "c1"), WHOLE);
        assert_eq!(serf_health(&c, l, "c1").unwrap().status, "passing");
        // From then on each minute, as before.
        next_tick(&c, l).await?;
        assert_eq!(left_of(&c, l, "c1"), WHOLE);
        Ok(())
    });
    sim.run()
}

// req: WIRE-001, SNAP-001
#[test]
fn a_second_restore_gives_the_whole_time_again() -> Result {
    // ruling: M8-Q15
    let mut sim = sim(400);
    let c = Cluster::start_nodes(&mut sim, &three());
    let c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let (l, archive) = with_an_archive(&c, &c1).await?;
        let first = restore(l, &archive).await?;
        sleep_until(first + 40 * SECOND).await;
        let second = restore(l, &archive).await?;
        sleep_until(second + 59 * SECOND).await;
        assert_eq!(left_of(&c, l, "old"), WHOLE);
        sleep_until(second + 62 * SECOND).await;
        assert_eq!(left_of(&c, l, "old"), REAPED);
        Ok(())
    });
    sim.run()
}

// req: WIRE-001, SNAP-001
#[test]
fn a_member_that_fails_after_a_restore_is_marked() -> Result {
    let mut sim = sim(200);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        let archive = save(l).await?;
        let at = restore(l, &archive).await?;
        sleep_until(at + 5 * SECOND).await;
        assert_eq!(serf_health(&c, l, "c1").unwrap().status, "passing");
        isolate_agent("c1", 3);
        within(10 * SECOND, "serfHealth critical", || {
            serf_health(&c, l, "c1").is_some_and(|h| h.status == "critical")
        })
        .await
    });
    sim.run()
}

/// Restores `archive`, in which the foreign node `old` is whole: `right` within 5 s, and `old` is there
/// until the 60 s have passed.
async fn right_at_once(c: &Cluster, l: usize, archive: &[u8], right: impl Fn() -> bool) -> Result {
    let at = restore(l, archive).await?;
    within(5 * SECOND, "the living members are right", right).await?;
    sleep_until(at + 59 * SECOND).await;
    assert_eq!(left_of(c, l, "old"), WHOLE);
    sleep_until(at + 62 * SECOND).await;
    assert_eq!(left_of(c, l, "old"), REAPED);
    Ok(())
}

// req: WIRE-001, SNAP-001
#[test]
fn a_restore_from_before_a_member_joined_registers_it_at_once() -> Result {
    // ruling: M8-Q15
    let mut sim = sim(300);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        c.started().await?;
        let l = established(&c, &c.all()).await?;
        next_tick(&c, l).await?;
        let id = node_uuid(100).to_string();
        as_a_member(l, "old", id, "192.0.2.9".into()).await?;
        // The server's own node is missing too.
        let own = format!("s{l}");
        let delete = enc(&DeregisterRequest {
            node: own.clone(),
            ..DeregisterRequest::default()
        });
        rpc(&addr(l), "Catalog.Deregister", &delete).await?;
        let archive = save(l).await?;
        c1.join().await?;
        let passing = |name: &str| serf_health(&c, l, name).is_some_and(|h| h.status == "passing");
        within(5 * SECOND, "c1 is registered", || passing("c1")).await?;
        right_at_once(&c, l, &archive, || passing("c1") && passing(&own)).await
    });
    sim.run()
}

// req: WIRE-001, SNAP-001
#[test]
fn a_restore_with_a_living_member_critical_marks_it_passing_at_once() -> Result {
    // ruling: M8-Q15
    let mut sim = sim(300);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        next_tick(&c, l).await?;
        let id = node_uuid(100).to_string();
        as_a_member(l, "old", id, "192.0.2.9".into()).await?;
        let critical = enc(&RegisterRequest {
            node: "c1".into(),
            id: node_uuid(101).to_string(),
            address: c1.ip(),
            check: Some(Box::new(HealthCheck {
                check_id: "serfHealth".into(), // server.md §10
                status: "critical".into(),
                ..HealthCheck::default()
            })),
            ..RegisterRequest::default()
        });
        rpc(&addr(l), "Catalog.Register", &critical).await?;
        assert_eq!(serf_health(&c, l, "c1").unwrap().status, "critical");
        let archive = save(l).await?;
        right_at_once(&c, l, &archive, || {
            serf_health(&c, l, "c1").is_some_and(|h| h.status == "passing")
        })
        .await
    });
    sim.run()
}

// req: WIRE-001, RFT-004, SNAP-001
#[test]
fn a_new_leader_after_a_restore_gives_the_agents_time_too() -> Result {
    // ruling: M8-Q15, M8-Q26
    let mut sim = sim(300);
    let c = Cluster::start_nodes(&mut sim, &three());
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 3);
    sim.client("test", async move {
        let (l, archive) = with_an_archive(&c, &c1).await?;
        restore(l, &archive).await?;
        transfer_leader(l).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|i| *i != l).collect();
        let new = c.wait_leader(&others).await?;
        let led = Instant::now();
        sleep_until(led + 40 * SECOND).await;
        for name in ["old", "c1"] {
            assert_eq!(left_of(&c, new, name), WHOLE, "{name}");
        }
        c1.join().await?;
        sleep_until(led + 62 * SECOND).await;
        assert_eq!(left_of(&c, new, "old"), REAPED);
        assert_eq!(left_of(&c, new, "c1"), WHOLE);
        Ok(())
    });
    sim.run()
}

/// Kills the leader `l` and starts it at once on its data; when it leads again, which is before its
/// pool has `c1`: its Raft is faster than its gossip.
async fn restart_the_leader(c: &Cluster, l: usize) -> Result<Instant> {
    let starts = c.starts(l);
    c.restart_node(l);
    // It leads on in the first moment, and the pool follows some milliseconds later.
    let leads = || {
        c.node(l)
            .filter(|n| c.starts(l) > starts && n.establishments() > 0)
    };
    let n = loop {
        if let Some(n) = leads() {
            break n;
        }
        tokio::time::sleep(support::TICK).await;
    };
    let members = n.membership().lan().members();
    assert!(members.iter().all(|m| m.name != "c1"), "{members:?}");
    Ok(Instant::now())
}

/// `n` servers and the client `c1` with its locks, whose leader is killed and starts at once:
/// nothing of `c1` is lost.
fn a_leader_restarts(n: usize) {
    let mut sim = sim(200);
    let c = Cluster::start_nodes(&mut sim, &NodeOpts { n, ..three() });
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, n);
    let cc = c.clone();
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        with_locks(l, "c1").await?;
        let led = restart_the_leader(&c, l).await?;
        while led.elapsed() < 130 * SECOND {
            tokio::time::sleep(SECOND).await;
            assert_eq!(left_of(&c, l, "c1"), WHOLE, "{:?}", led.elapsed());
            assert_eq!(serf_health(&c, l, "c1").unwrap().status, "passing");
        }
        assert_eq!(support::alive(&c, l), n + 1);
        Ok(())
    });
    cc.run(&mut sim);
}

// req: WIRE-001, RFT-004
#[test]
fn a_leader_that_restarts_quickly_keeps_the_agents() {
    // ruling: M8-Q26
    a_leader_restarts(3);
}

// req: WIRE-001, RFT-004
#[test]
fn a_lone_server_that_restarts_keeps_the_agents() {
    // ruling: M8-Q26
    a_leader_restarts(1);
}

/// unsu text (ruling M8-Q26).
const ALONE: &str = "this leader sees no other living member";

// req: WIRE-001, RFT-004
#[test]
fn a_lone_server_reaps_after_ten_minutes_without_a_member() {
    // ruling: M8-Q26
    let mut sim = sim(700);
    let c = Cluster::start_nodes(&mut sim, &NodeOpts { n: 1, ..three() });
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 1);
    let cc = c.clone();
    let logs = capture::Logs::default();
    let seen = logs.clone();
    sim.client("test", async move {
        let l = with_c1(&c, &mut c1).await?;
        with_locks(l, "c1").await?;
        isolate_agent("c1", 1);
        let led = restart_the_leader(&c, l).await?;
        sleep_until(led + 59 * SECOND).await;
        assert_eq!(seen.count(Level::WARN, ALONE), 0);
        sleep_until(led + 598 * SECOND).await;
        assert_eq!(left_of(&c, l, "c1"), WHOLE);
        assert_eq!(seen.count(Level::WARN, ALONE), 1);
        sleep_until(led + 602 * SECOND).await;
        assert_eq!(left_of(&c, l, "c1"), REAPED);
        assert_eq!(seen.count(Level::WARN, ALONE), 1);
        Ok(())
    });
    tracing::subscriber::with_default(logs, || cc.run(&mut sim));
}

// req: WIRE-001, RFT-004
#[test]
fn a_leader_cut_off_from_the_gossip_of_its_cluster_reaps_nothing() -> Result {
    // ruling: M8-Q26: `s3` has another gossip key than the others, and leads by Raft all the same.
    let mut sim = sim(900);
    let key = format!("encrypt = \"{}AQE=\"", "AQEB".repeat(10));
    let opts = NodeOpts {
        host_hcl: vec![String::new(), String::new(), key],
        ..three()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let mut c1 = Agent::start(&mut sim, ("c1", 101), CLIENT_TAGS, 2);
    let logs = capture::Logs::default();
    let seen = logs.clone();
    sim.client("test", async move {
        c.started().await?;
        if established(&c, &c.all()).await? == 3 {
            transfer_leader(3).await?;
        }
        let l = established(&c, &[1, 2]).await?;
        c1.join().await?;
        within(5 * SECOND, "c1 is registered", || {
            serf_health(&c, l, "c1").is_some()
        })
        .await?;
        with_locks(l, "c1").await?;
        let to = node_uuid(3).to_string();
        support::transfer_to(l, Some(&to)).await??;
        established(&c, &[3]).await?;
        assert_eq!(support::alive(&c, 3), 1);
        let led = Instant::now();
        sleep_until(led + 700 * SECOND).await;
        assert_eq!(c.leader(&c.all()), Some(3));
        assert_eq!(left_of(&c, 3, "c1"), WHOLE);
        assert_eq!(seen.count(Level::WARN, ALONE), 1, "{:?}", seen.lines());
        Ok(())
    });
    tracing::subscriber::with_default(logs, || sim.run())
}
