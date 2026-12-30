//! `Catalog.*` and `Health.*` reads over RPC (`rpc.md` §5.1, §9.5, §9.16 g, §9.17 s to u;
//! `http-api.md` §3.4.2, §4.3, §4.4, §7.7; rulings M4c-Q126 to Q131).
//!
//! The state of `rpc.md` §9.17 s and t: nodes `n-a` {`env` `prod`, `rack` `r1`} and `n-b`
//! {`env` `prod`, `rack` `r2`}; `web` with tags `a`, `common` on `n-a` and `b`, `common` on
//! `n-b`; `db` on `n-b`; `hf-1` passing, `hf-2` warning and `hf-3` critical instances of `hf` on
//! `n-a`; checks `c-web` on `n-a`'s `web`, `c-web-b` on `n-b`'s, `c-db` on `db` and the node
//! check `n-a-node` of `n-a`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::collections::BTreeMap;
use std::time::Duration;

use kiyome_rpc::{CallError, EMPTY_MAP};
use serde::Serialize;
use serde::de::{DeserializeOwned, IgnoredAny};
use serde_json::{Value, json};
use support::{
    Cluster, Opts, Raw, Result, TICK, addr, coordinate_batch, enc, raw, rpc, sim, snapshot_call,
    snapshot_header, w17,
};
use tokio::time::Instant;
use unsu_rpc::Request;
use unsu_server::raft::MAX_ENTRY;
use unsu_server::{Permit, REQUEST_TOO_LARGE, Server};
use unsu_state::{IndexKey, Table, TableIndexFor as _};
use unsu_structs::go::Opaque;
use unsu_structs::{
    ChecksInStateRequest, ConnectProxyConfig, CoordinateCoordinate, DCSpecificRequest,
    DeregisterRequest, HealthCheck, IndexedCheckServiceNodes, IndexedHealthChecks,
    IndexedNodeServiceList, IndexedNodeServices, IndexedNodes, IndexedPreparedQueries,
    IndexedServiceNodes, IndexedServices, Node, NodeService, NodeSpecificRequest, PreparedQuery,
    PreparedQueryRequest, QueryMeta, QuerySource, RegisterRequest, ServiceQuery,
    ServiceSpecificRequest, TxnOp, TxnRequest, TxnResponse, TxnServiceOp, Weights,
};

/// "At once", on a pool already used.
const AT_ONCE: Duration = Duration::from_millis(50);
/// rpc.md §9.17 s, ruling M4c-Q126: the prefix of every `Filter` refusal.
const EVALUATOR: &str = "Failed to create boolean expression evaluator: ";

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

fn nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap()
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

/// Calls `method` on host `i` and returns the reply body and how long it took.
async fn timed(i: usize, method: &str, body: &[u8]) -> (Vec<u8>, Duration) {
    let start = Instant::now();
    let reply = rpc(&addr(i), method, body).await.unwrap();
    (reply, start.elapsed())
}

/// The `Error` of a refused call.
async fn refused(i: usize, method: &str, body: &[u8]) -> String {
    match rpc(&addr(i), method, body).await {
        Err(CallError::Remote(e)) => e,
        other => panic!("{method} on s{i}: {other:?}"),
    }
}

fn service(id: &str, name: &str, tags: &[&str]) -> NodeService {
    NodeService {
        id: id.into(),
        service: name.into(),
        tags: (!tags.is_empty()).then(|| strings(tags)),
        port: 80,
        ..NodeService::default()
    }
}

fn check(id: &str, service_id: &str, status: &str) -> HealthCheck {
    HealthCheck {
        check_id: id.into(),
        name: id.into(),
        service_id: service_id.into(),
        status: status.into(),
        ..HealthCheck::default()
    }
}

/// A `Catalog.Register` of `node` at `address` with `meta`, `service` and `checks`; it names
/// the datacenter, as the probe of `rpc.md` §9.17 does.
fn register(
    node: &str,
    address: &str,
    meta: &[(&str, &str)],
    service: Option<NodeService>,
    checks: Vec<HealthCheck>,
) -> Vec<u8> {
    enc(&RegisterRequest {
        node: node.into(),
        address: address.into(),
        datacenter: "dc1".into(),
        node_meta: (!meta.is_empty()).then(|| pairs(meta)),
        service: service.map(Box::new),
        checks: Some(checks),
        ..RegisterRequest::default()
    })
}

fn pairs<M: FromIterator<(String, String)>>(meta: &[(&str, &str)]) -> M {
    meta.iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

const N_A: &[(&str, &str)] = &[("env", "prod"), ("rack", "r1")];
const N_B: &[(&str, &str)] = &[("env", "prod"), ("rack", "r2")];

/// The registrations of the state of rpc.md §9.17 s and t.
fn state() -> Vec<Vec<u8>> {
    let a = |s, c| register("n-a", "192.0.2.1", N_A, s, c);
    let b = |s, c| register("n-b", "192.0.2.2", N_B, s, c);
    vec![
        a(
            Some(service("web", "web", &["a", "common"])),
            vec![check("c-web", "web", "passing")],
        ),
        a(
            Some(service("hf-1", "hf", &[])),
            vec![check("c-hf-1", "hf-1", "passing")],
        ),
        a(
            Some(service("hf-2", "hf", &[])),
            vec![check("c-hf-2", "hf-2", "warning")],
        ),
        a(
            Some(service("hf-3", "hf", &[])),
            vec![check("c-hf-3", "hf-3", "critical")],
        ),
        a(None, vec![check("n-a-node", "", "passing")]),
        b(
            Some(service("web", "web", &["b", "common"])),
            vec![check("c-web-b", "web", "passing")],
        ),
        b(
            Some(service("db", "db", &[])),
            vec![check("c-db", "db", "passing")],
        ),
    ]
}

/// Sends `registrations` to host `i`, each answered `{}`.
async fn write_all(i: usize, registrations: Vec<Vec<u8>>) -> Result {
    for r in registrations {
        assert_eq!(rpc(&addr(i), "Catalog.Register", &r).await?, EMPTY_MAP);
    }
    Ok(())
}

/// Starts host 1, waits for it to lead and opens the test pool.
async fn up(c: &Cluster) -> Result {
    c.started().await?;
    c.wait_leader(&[1]).await?;
    rpc(&addr(1), "Status.Leader", &EMPTY_MAP).await?;
    Ok(())
}

/// The query options of a read.
#[derive(Clone, Default)]
struct Q {
    min: u64,
    wait: Duration,
    allow_not_modified: bool,
    stale: bool,
    filter: String,
    meta: Vec<(&'static str, &'static str)>,
    source: &'static str,
}

impl Q {
    fn filter(f: &str) -> Self {
        Self {
            filter: f.into(),
            ..Self::default()
        }
    }

    fn source(&self) -> QuerySource {
        QuerySource {
            node: self.source.into(),
            ..QuerySource::default()
        }
    }

    fn meta<M: FromIterator<(String, String)>>(&self) -> Option<M> {
        (!self.meta.is_empty()).then(|| pairs(&self.meta))
    }
}

/// The body of a read `method` of `arg` (a service, node or state name; unused by the list
/// methods) with `q`.
fn body(method: &str, arg: &str, q: &Q) -> Vec<u8> {
    match method {
        "Catalog.ListNodes" | "Catalog.ListServices" => enc(&DCSpecificRequest {
            min_query_index: q.min,
            max_query_time: nanos(q.wait),
            allow_not_modified_response: q.allow_not_modified,
            allow_stale: q.stale,
            filter: q.filter.clone(),
            node_meta_filters: q.meta(),
            source: q.source(),
            ..DCSpecificRequest::default()
        }),
        "Catalog.ServiceNodes" | "Health.ServiceChecks" | "Health.ServiceNodes" => {
            enc(&ServiceSpecificRequest {
                service_name: arg.into(),
                min_query_index: q.min,
                max_query_time: nanos(q.wait),
                allow_not_modified_response: q.allow_not_modified,
                allow_stale: q.stale,
                filter: q.filter.clone(),
                node_meta_filters: q.meta(),
                source: q.source(),
                ..ServiceSpecificRequest::default()
            })
        }
        "Catalog.NodeServices" | "Catalog.NodeServiceList" | "Health.NodeChecks" => {
            enc(&NodeSpecificRequest {
                node: arg.into(),
                min_query_index: q.min,
                max_query_time: nanos(q.wait),
                allow_not_modified_response: q.allow_not_modified,
                allow_stale: q.stale,
                filter: q.filter.clone(),
                ..NodeSpecificRequest::default()
            })
        }
        "Health.ChecksInState" => enc(&ChecksInStateRequest {
            state: arg.into(),
            min_query_index: q.min,
            max_query_time: nanos(q.wait),
            allow_not_modified_response: q.allow_not_modified,
            allow_stale: q.stale,
            filter: q.filter.clone(),
            node_meta_filters: q.meta(),
            source: q.source(),
            ..ChecksInStateRequest::default()
        }),
        other => panic!("not a read: {other}"),
    }
}

/// The entries of a read reply, `None` for a nil list: node names for `Catalog.ListNodes`,
/// the instances' node names for the service reads, `<node>/<check ID>` for the check reads,
/// service IDs for the node reads and service names for `Catalog.ListServices`.
fn entries(method: &str, reply: &[u8]) -> Option<Vec<String>> {
    let checks = |r: IndexedHealthChecks| {
        r.health_checks.map(|l| {
            l.into_iter()
                .map(|c| format!("{}/{}", c.node, c.check_id))
                .collect()
        })
    };
    match method {
        "Catalog.ListNodes" => de::<IndexedNodes>(reply)
            .nodes
            .map(|l| l.into_iter().map(|n| n.node).collect()),
        "Catalog.ListServices" => de::<IndexedServices>(reply)
            .services
            .map(|m| m.into_keys().collect()),
        "Catalog.ServiceNodes" => de::<IndexedServiceNodes>(reply)
            .service_nodes
            .map(|l| l.into_iter().map(|s| s.node).collect()),
        "Health.ServiceNodes" => de::<IndexedCheckServiceNodes>(reply)
            .nodes
            .map(|l| l.into_iter().map(|n| n.node.unwrap().node).collect()),
        "Catalog.NodeServices" => de::<IndexedNodeServices>(reply)
            .node_services
            .and_then(|n| n.services)
            .map(|m| m.into_keys().collect()),
        "Catalog.NodeServiceList" => de::<IndexedNodeServiceList>(reply)
            .node_services
            .services
            .map(|l| l.into_iter().map(|s| s.id).collect()),
        "Health.NodeChecks" | "Health.ServiceChecks" | "Health.ChecksInState" => checks(de(reply)),
        other => panic!("not a read: {other}"),
    }
}

/// The node of an entry of [`entries`].
fn node_of(entry: &str) -> &str {
    entry.split('/').next().unwrap()
}

/// The nine reads of rpc.md §9.17 s with their argument.
const READS: [(&str, &str); 9] = [
    ("Catalog.ListNodes", ""),
    ("Catalog.ListServices", ""),
    ("Catalog.ServiceNodes", "web"),
    ("Catalog.NodeServices", "n-b"),
    ("Catalog.NodeServiceList", "n-b"),
    ("Health.NodeChecks", "n-b"),
    ("Health.ServiceChecks", "web"),
    ("Health.ServiceNodes", "web"),
    ("Health.ChecksInState", "any"),
];

/// rpc.md §9.16 g: the query meta of every read reply.
fn assert_meta(method: &str, reply: &[u8], index: u64) {
    let m: QueryMeta = de(reply);
    assert_eq!(
        (
            m.index,
            m.known_leader,
            m.last_contact,
            m.consistency_level.as_str()
        ),
        (index, true, 0, ""),
        "{method}"
    );
    assert!(!m.not_modified, "{method}");
}

// req: CAT-001, CAT-003, WIRE-004
#[test]
#[allow(
    clippy::too_many_lines,
    reason = "one assertion per method of the reply table"
)]
fn catalog_reads_answer_each_method() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        write_all(1, state()).await?;
        let s = c.server(1).unwrap().reader().snapshot();
        // http-api.md §4.3; ruling M4c-Q131: the local datacenter, no query meta.
        let (reply, took) = timed(1, "Catalog.ListDatacenters", &EMPTY_MAP).await;
        assert!(took <= AT_ONCE, "{took:?}");
        assert_eq!(de::<Vec<String>>(&reply), ["dc1"]);
        let q = Q::default();
        let read = |method: &'static str, arg: &'static str| {
            let b = body(method, arg, &q);
            async move { rpc(&addr(1), method, &b).await.unwrap() }
        };

        // http-api.md §4.3: by name; index nodes and services (§3.4.2).
        let reply = read("Catalog.ListNodes", "").await;
        assert_meta(
            "ListNodes",
            &reply,
            s.table_index_for(&[Table::Nodes, Table::Services]),
        );
        let nodes = de::<IndexedNodes>(&reply).nodes.unwrap();
        assert_eq!(nodes.len(), 2);
        assert_eq!(
            (nodes[0].node.as_str(), nodes[0].address.as_str()),
            ("n-a", "192.0.2.1")
        );
        assert_eq!(nodes[1].meta, Some(pairs(N_B)));

        // http-api.md §4.3: name to the union of tags.
        let reply = read("Catalog.ListServices", "").await;
        assert_meta(
            "ListServices",
            &reply,
            s.table_index_for(&[Table::Services]),
        );
        let services = de::<IndexedServices>(&reply).services.unwrap();
        let want: Vec<(String, Vec<String>)> = vec![
            ("db".into(), vec![]),
            ("hf".into(), vec![]),
            ("web".into(), strings(&["a", "common", "b"])),
        ];
        assert_eq!(services.into_iter().collect::<Vec<_>>(), want);

        // http-api.md §4.3: the node fields and the `Service*` fields.
        let reply = read("Catalog.ServiceNodes", "web").await;
        assert_meta("ServiceNodes", &reply, s.service_index("web"));
        let sn = de::<IndexedServiceNodes>(&reply).service_nodes.unwrap();
        assert_eq!(sn.len(), 2);
        let web = s.node_services("n-a").find(|x| x.id == "web").unwrap();
        assert_eq!(
            (
                sn[0].node.as_str(),
                sn[0].address.as_str(),
                sn[0].service_id.as_str(),
                sn[0].service_name.as_str(),
                sn[0].service_port,
                sn[0].service_tags.clone(),
                sn[0].node_meta.clone(),
                sn[0].datacenter.as_str(),
            ),
            (
                "n-a",
                "192.0.2.1",
                "web",
                "web",
                80,
                Some(strings(&["a", "common"])),
                Some(pairs(N_A)),
                "dc1",
            )
        );
        // ruling: M4c-Q142: registered without `Weights`, stored with {1, 1}.
        let ones = Weights {
            passing: 1,
            warning: 1,
        };
        assert_eq!(sn[0].service_weights, ones);
        assert_eq!(web.weights.as_deref(), Some(&ones));
        // fixtures/api/recorded/catalog.json `service-web`: the instance's own indexes.
        assert_eq!(
            (sn[0].create_index, sn[0].modify_index),
            (web.create_index, web.modify_index)
        );
        // ruling: M4c-Q129: nil for an unknown service.
        let reply = read("Catalog.ServiceNodes", "nope").await;
        assert_meta("ServiceNodes", &reply, s.service_index("nope"));
        assert_eq!(de::<IndexedServiceNodes>(&reply).service_nodes, None);

        // http-api.md §4.3: `Services` a map by ID; index the node's entry.
        let reply = read("Catalog.NodeServices", "n-b").await;
        assert_meta(
            "NodeServices",
            &reply,
            s.index_entry(&IndexKey::Node("n-b".into())),
        );
        let ns = de::<IndexedNodeServices>(&reply).node_services.unwrap();
        assert_eq!(ns.node.unwrap().node, "n-b");
        let ids: Vec<String> = ns.services.unwrap().into_keys().collect();
        assert_eq!(ids, ["db", "web"]);
        // http-api.md §4.3: an unknown node is nil, index 1.
        let reply = read("Catalog.NodeServices", "nope").await;
        assert_meta("NodeServices", &reply, 1);
        assert_eq!(de::<IndexedNodeServices>(&reply).node_services, None);

        // http-api.md §4.3: `Services` a list.
        let reply = read("Catalog.NodeServiceList", "n-b").await;
        assert_meta(
            "NodeServiceList",
            &reply,
            s.index_entry(&IndexKey::Node("n-b".into())),
        );
        let nl = de::<IndexedNodeServiceList>(&reply).node_services;
        assert_eq!(nl.node.unwrap().node, "n-b");
        let ids: Vec<String> = nl.services.unwrap().into_iter().map(|x| x.id).collect();
        assert_eq!(ids, ["db", "web"]);

        // http-api.md §4.4: check lists; index checks.
        let checks_index = s.table_index_for(&[Table::Checks]);
        for (method, arg, want) in [
            (
                "Health.NodeChecks",
                "n-a",
                &[
                    "n-a/c-hf-1",
                    "n-a/c-hf-2",
                    "n-a/c-hf-3",
                    "n-a/c-web",
                    "n-a/n-a-node",
                ][..],
            ),
            ("Health.ServiceChecks", "web", &["n-a/c-web", "n-b/c-web-b"]),
            (
                "Health.ChecksInState",
                "passing",
                &[
                    "n-a/c-hf-1",
                    "n-a/c-web",
                    "n-a/n-a-node",
                    "n-b/c-db",
                    "n-b/c-web-b",
                ],
            ),
        ] {
            let reply = read(method, arg).await;
            assert_meta(method, &reply, checks_index);
            assert_eq!(entries(method, &reply), Some(strings(want)), "{method}");
        }

        // http-api.md §4.4: `Checks` holds the service's checks and the node's.
        let reply = read("Health.ServiceNodes", "web").await;
        assert_meta("Health.ServiceNodes", &reply, s.service_index("web"));
        let csn = de::<IndexedCheckServiceNodes>(&reply).nodes.unwrap();
        let got: Vec<(String, String, Vec<String>)> = csn
            .into_iter()
            .map(|n| {
                (
                    n.node.unwrap().node,
                    n.service.unwrap().id,
                    n.checks.unwrap().into_iter().map(|c| c.check_id).collect(),
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                ("n-a".into(), "web".into(), strings(&["c-web", "n-a-node"])),
                ("n-b".into(), "web".into(), strings(&["c-web-b"])),
            ]
        );
        Ok(())
    });
    sim.run().unwrap();

    // Without a leader: a server that never bootstraps answers it all the same, at once.
    let mut sim = support::sim(60);
    let opts = Opts {
        no_bootstrap: true,
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        c.started().await?;
        // A pool of its own: the test pool still holds the first simulation's session.
        let start = Instant::now();
        let dcs: Vec<String> = support::call(&addr(1), "Catalog.ListDatacenters").await;
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        assert_eq!(dcs, ["dc1"]);
        assert_eq!(c.server(1).unwrap().leader_addr(), None);
        Ok(())
    });
    sim.run().unwrap();
}

// req: CAT-001
#[test]
fn service_weights_default_on_every_write_path() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        // A `Catalog.Register` and a Txn service `set`, both without `Weights`.
        write_all(
            1,
            vec![
                register(
                    "n-r",
                    "192.0.2.1",
                    &[],
                    Some(service("w", "w", &[])),
                    vec![],
                ),
                register("n-t", "192.0.2.2", &[], None, vec![]),
            ],
        )
        .await?;
        let op = TxnOp {
            service: Some(Box::new(TxnServiceOp {
                node: "n-t".into(),
                service: service("w", "w", &[]),
                verb: "set".into(),
            })),
            ..TxnOp::default()
        };
        let txn = enc(&TxnRequest {
            ops: Some(vec![op]),
            ..TxnRequest::default()
        });
        let reply: TxnResponse = de(&rpc(&addr(1), "Txn.Apply", &txn).await?);
        assert_eq!(reply.errors, None);
        // ruling: M4c-Q142: every read shows {1, 1}.
        let ones = Weights {
            passing: 1,
            warning: 1,
        };
        let q = Q::default();
        let reply = rpc(
            &addr(1),
            "Catalog.ServiceNodes",
            &body("Catalog.ServiceNodes", "w", &q),
        )
        .await?;
        let sn = de::<IndexedServiceNodes>(&reply).service_nodes.unwrap();
        let got: Vec<_> = sn
            .iter()
            .map(|x| (x.node.as_str(), &x.service_weights))
            .collect();
        assert_eq!(got, [("n-r", &ones), ("n-t", &ones)]);
        let reply = rpc(
            &addr(1),
            "Health.ServiceNodes",
            &body("Health.ServiceNodes", "w", &q),
        )
        .await?;
        let nodes = de::<IndexedCheckServiceNodes>(&reply).nodes.unwrap();
        assert_eq!(nodes.len(), 2);
        for n in nodes {
            assert_eq!(n.service.unwrap().weights.as_deref(), Some(&ones));
        }
        for node in ["n-r", "n-t"] {
            let reply = rpc(
                &addr(1),
                "Catalog.NodeServices",
                &body("Catalog.NodeServices", node, &q),
            )
            .await?;
            let ns = de::<IndexedNodeServices>(&reply).node_services.unwrap();
            let w = ns.services.unwrap().swap_remove("w").unwrap().unwrap();
            assert_eq!(w.weights.as_deref(), Some(&ones), "{node}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// Blocks `method` of `arg` on its current index with `MaxQueryTime` 6 s, sends the
/// `Catalog.Register` `write` 1 s later, and returns the index before, the reply's index and
/// its time from the send (`http-api.md` §3.4.2 runs W, W2, W3).
async fn wake(method: &'static str, arg: &'static str, write: Vec<u8>) -> (u64, u64, Duration) {
    let (before, reply, took) = wake_on(method, arg, "Catalog.Register", write).await;
    (before, de::<QueryMeta>(&reply).index, took)
}

/// [`wake`] with the write `write_method`; returns the reply itself.
async fn wake_on(
    method: &'static str,
    arg: &'static str,
    write_method: &str,
    write: Vec<u8>,
) -> (u64, Vec<u8>, Duration) {
    let wait = Duration::from_secs(6);
    let (first, _) = timed(1, method, &body(method, arg, &Q::default())).await;
    let before = de::<QueryMeta>(&first).index;
    let q = Q {
        min: before,
        wait,
        ..Q::default()
    };
    let blocked = tokio::spawn(async move { timed(1, method, &body(method, arg, &q)).await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        rpc(&addr(1), write_method, &write).await.unwrap(),
        EMPTY_MAP
    );
    let (reply, took) = blocked.await.unwrap();
    (before, reply, took)
}

fn woke(method: &str, (before, after, took): (u64, u64, Duration)) {
    assert!(after > before, "{method}: {before} -> {after}");
    assert!(
        took >= Duration::from_secs(1) && took <= Duration::from_millis(1200),
        "{method}: {took:?}"
    );
}

// req: WIRE-004, CAT-001
#[test]
fn catalog_indexes_and_wakes_follow_http_api_3_4_2() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        write_all(1, state()).await?;
        // http-api.md §3.4.2 run W3: a service register does not wake `catalog/nodes`, but a
        // fresh read reports a higher index.
        let w3 = register(
            "n-a",
            "192.0.2.1",
            N_A,
            Some(service("w3", "w3", &[])),
            vec![],
        );
        let (before, after, took) = wake("Catalog.ListNodes", "", w3).await;
        assert_eq!(after, before);
        assert!(took >= Duration::from_secs(6), "{took:?}");
        assert!(took <= Duration::from_millis(6400), "{took:?}");
        let (fresh, _) = timed(
            1,
            "Catalog.ListNodes",
            &body("Catalog.ListNodes", "", &Q::default()),
        )
        .await;
        assert!(de::<QueryMeta>(&fresh).index > before);

        // Run W: a node check wakes `health/service/:name`.
        let node_check = register(
            "n-a",
            "192.0.2.1",
            N_A,
            None,
            vec![check("n-a-node-2", "", "passing")],
        );
        woke(
            "Health.ServiceNodes",
            wake("Health.ServiceNodes", "web", node_check).await,
        );
        // Run W2: a service register wakes `catalog/node-services/:node`.
        let svc = register(
            "n-b",
            "192.0.2.2",
            N_B,
            Some(service("w2", "w2", &[])),
            vec![],
        );
        woke(
            "Catalog.NodeServiceList",
            wake("Catalog.NodeServiceList", "n-b", svc).await,
        );
        // server.md §5.6: the node in another spelling, read and woken alike.
        for method in ["Catalog.NodeServiceList", "Catalog.NodeServices"] {
            let port = u16::try_from(method.len()).unwrap();
            let mut w2 = service("w2", "w2", &[]);
            w2.port = port.into();
            let svc = register("n-b", "192.0.2.2", N_B, Some(w2), vec![]);
            woke(method, wake(method, "N-B", svc).await);
        }
        // Run W2: a status change wakes `health/state/any`.
        let status = register(
            "n-a",
            "192.0.2.1",
            N_A,
            None,
            vec![check("c-web", "web", "warning")],
        );
        woke(
            "Health.ChecksInState",
            wake("Health.ChecksInState", "any", status).await,
        );
        // ruling: M4c-Q148: a deregistration answers a blocked node read at once, with the
        // index 1 of an unknown node (http-api.md §4.3) and no node.
        for method in ["Catalog.NodeServices", "Catalog.NodeServiceList"] {
            let gone = enc(&DeregisterRequest {
                node: "n-b".into(),
                datacenter: "dc1".into(),
                ..DeregisterRequest::default()
            });
            let (before, reply, took) = wake_on(method, "n-b", "Catalog.Deregister", gone).await;
            assert!(before > 1, "{method}");
            assert_meta(method, &reply, 1);
            assert_eq!(entries(method, &reply), None, "{method}");
            assert!(
                took >= Duration::from_secs(1) && took <= Duration::from_millis(1200),
                "{method}: {took:?}"
            );
            write_all(1, state()).await?;
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, CAT-003
#[test]
fn a_read_of_a_service_hears_what_changes_its_answer_alone() {
    let mut sim = sim(300);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        for method in ["Catalog.ServiceNodes", "Health.ServiceNodes"] {
            let node = |address: &str, port: i64, checks| {
                let mut s = service("s1", "solo", &[]);
                s.port = port;
                register("n-a", address, N_A, Some(s), checks)
            };
            let first = node("192.0.2.1", 1, vec![]);
            woke(method, wake(method, "solo", first).await);
            for write in [
                node("192.0.2.9", 1, vec![]),
                node("192.0.2.9", 2, vec![]),
                node("192.0.2.9", 2, vec![check("own", "s1", "passing")]),
                node("192.0.2.9", 2, vec![check("of-node", "", "passing")]),
            ] {
                woke(method, wake(method, "solo", write).await);
            }
            // Another service, on another node: no answer before the time is over.
            let port = i64::try_from(method.len())?;
            let mut other = service("o1", "other", &[]);
            other.port = port;
            let other = register("n-b", "192.0.2.2", N_B, Some(other), vec![]);
            let (before, after, took) = wake(method, "solo", other).await;
            assert_eq!(after, before, "{method}");
            assert!(took >= Duration::from_secs(6), "{method}: {took:?}");
            // The last instance.
            let gone = enc(&DeregisterRequest {
                node: "n-a".into(),
                datacenter: "dc1".into(),
                ..DeregisterRequest::default()
            });
            let (before, reply, took) = wake_on(method, "solo", "Catalog.Deregister", gone).await;
            let after = de::<QueryMeta>(&reply).index;
            woke(method, (before, after, took));
            assert_eq!(entries(method, &reply).unwrap_or_default().len(), 0);
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004, CAT-001
#[test]
fn services_in_another_case_answer_as_server_md_5_6() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let a = |name: &str, tag: &str| {
            let checks = vec![check("c", "s1", "passing")];
            let s = Some(service("s1", name, &[tag]));
            register("n-a", "192.0.2.1", N_A, s, checks)
        };
        let b = Some(service("s1", "API", &["b"]));
        let b = register("n-b", "192.0.2.2", N_B, b, vec![]);
        write_all(1, vec![a("api", "a"), b]).await?;
        // Any spelling finds both instances, and hears of a change to either.
        for (i, method) in ["Catalog.ServiceNodes", "Health.ServiceNodes"]
            .into_iter()
            .enumerate()
        {
            let reply = rpc(&addr(1), method, &body(method, "Api", &Q::default())).await?;
            assert_eq!(entries(method, &reply).unwrap().len(), 2, "{method}");
            woke(
                method,
                wake(method, "Api", a("api", &format!("t{i}"))).await,
            );
        }
        // The list has each spelling, with its own tags, filtered or not.
        for q in [Q::default(), Q::filter("ServicePort != 1")] {
            let b = body("Catalog.ListServices", "", &q);
            let reply = rpc(&addr(1), "Catalog.ListServices", &b).await?;
            let listed: Vec<_> = de::<IndexedServices>(&reply)
                .services
                .unwrap()
                .into_iter()
                .collect();
            let want = [("API", "b"), ("api", "t1")];
            assert_eq!(listed, want.map(|(n, t)| (n.to_owned(), strings(&[t]))));
        }
        // The exception: a check must spell its service as it is stored.
        let bound = register(
            "n-a",
            "192.0.2.1",
            N_A,
            None,
            vec![check("c2", "S1", "passing")],
        );
        assert_eq!(
            refused(1, "Catalog.Register", &bound).await,
            "Unknown service ID 'S1' for check ID 'c2'"
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: WIRE-004
#[test]
fn not_modified_only_for_list_nodes_and_list_services() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        write_all(1, state()).await?;
        let wait = Duration::from_secs(2);
        // rpc.md §9.5 B4, B5; ruling M4c-Q130.
        for (method, arg) in [
            ("Catalog.ListNodes", ""),
            ("Catalog.ListServices", ""),
            ("Catalog.ServiceNodes", "web"),
            ("Catalog.NodeServices", "n-b"),
            ("Health.ServiceNodes", "web"),
            ("Health.NodeChecks", "n-b"),
            ("Health.ChecksInState", "any"),
        ] {
            let (first, _) = timed(1, method, &body(method, arg, &Q::default())).await;
            let index = de::<QueryMeta>(&first).index;
            let q = Q {
                min: index,
                wait,
                allow_not_modified: true,
                ..Q::default()
            };
            let (reply, took) = timed(1, method, &body(method, arg, &q)).await;
            assert!(took >= wait, "{method}: {took:?}");
            assert!(took <= Duration::from_millis(2200), "{method}: {took:?}");
            let m: QueryMeta = de(&reply);
            assert_eq!(m.index, index, "{method}");
            let lists = method.ends_with("ListNodes") || method.ends_with("ListServices");
            assert_eq!(m.not_modified, lists, "{method}");
            let payload = if lists { None } else { entries(method, &first) };
            assert_eq!(entries(method, &reply), payload, "{method}");
        }
        // With the flag false, the payload; with an index behind, at once with the payload.
        let method = "Catalog.ListNodes";
        let (first, _) = timed(1, method, &body(method, "", &Q::default())).await;
        let index = de::<QueryMeta>(&first).index;
        let q = Q {
            min: index,
            wait,
            ..Q::default()
        };
        let (reply, _) = timed(1, method, &body(method, "", &q)).await;
        assert!(!de::<QueryMeta>(&reply).not_modified);
        assert_eq!(entries(method, &reply), Some(strings(&["n-a", "n-b"])));
        let q = Q {
            min: 1,
            wait,
            allow_not_modified: true,
            ..Q::default()
        };
        let (reply, took) = timed(1, method, &body(method, "", &q)).await;
        assert!(took <= AT_ONCE, "{took:?}");
        assert!(!de::<QueryMeta>(&reply).not_modified);
        assert_eq!(entries(method, &reply), Some(strings(&["n-a", "n-b"])));
        Ok(())
    });
    sim.run().unwrap();
}

/// rpc.md §9.17 s: the selector that keeps one entry, and that entry, per method of
/// [`READS`].
const SELECTORS: [&str; 9] = [
    "Node == \"n-a\"",
    "ServiceName == \"web\"",
    "Node == \"n-a\"",
    "Service == \"db\"",
    "Service == \"db\"",
    "ServiceName == \"db\"",
    "Node == \"n-a\"",
    "Node.Node == \"n-a\"",
    "Node == \"n-a\" and CheckID == \"c-web\"",
];
const KEPT: [&str; 9] = [
    "n-a",
    "web",
    "n-a",
    "db",
    "db",
    "n-b/c-db",
    "n-a/c-web",
    "n-a",
    "n-a/c-web",
];

/// Calls `method` on `raw`, expects an `Error` that `check` accepts with the body `{}`, then
/// `Status.Leader` on the same stream (`rpc.md` §3.1).
async fn refused_then_leader(
    raw: &mut Raw,
    method: &str,
    body: &[u8],
    check: impl Fn(&str) -> bool,
) -> Result {
    let (error, reply) = raw.call(method, body).await?;
    assert!(check(&error), "{method}: {error}");
    assert_eq!(reply, EMPTY_MAP, "{method}");
    let (error, reply) = raw.call("Status.Leader", &EMPTY_MAP).await?;
    assert_eq!((error.as_str(), de::<String>(&reply)), ("", addr(1)));
    Ok(())
}

// req: CAT-003, WIRE-004
#[test]
fn catalog_filters_follow_section_9_17() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let mut raw = Raw::open(&addr(1)).await?;
        let nope = format!("{EVALUATOR}Selector \"Nope\" is not valid");
        // ruling: M4c-Q126: checked at parse time, so refused with nothing to match.
        let b = body("Catalog.ListNodes", "", &Q::filter("Nope == 1"));
        refused_then_leader(&mut raw, "Catalog.ListNodes", &b, |e| e == nope).await?;
        write_all(1, state()).await?;
        for ((method, arg), (selector, kept)) in
            READS.into_iter().zip(SELECTORS.into_iter().zip(KEPT))
        {
            // rpc.md §9.17 s: one entry kept.
            let reply = rpc(&addr(1), method, &body(method, arg, &Q::filter(selector))).await?;
            assert_eq!(entries(method, &reply).unwrap(), [kept], "{method}");
            let b = body(method, arg, &Q::filter("Nope == 1"));
            refused_then_leader(&mut raw, method, &b, |e| e == nope).await?;
            let b = body(method, arg, &Q::filter("Node =="));
            refused_then_leader(&mut raw, method, &b, |e| e.starts_with(EVALUATOR)).await?;
        }
        // A `Filter` that fails while matching answers at once too.
        let current = de::<QueryMeta>(
            &rpc(
                &addr(1),
                "Catalog.ListNodes",
                &body("Catalog.ListNodes", "", &Q::default()),
            )
            .await?,
        )
        .index;
        let q = Q {
            min: current,
            wait: Duration::from_secs(30),
            filter: "CreateIndex matches \"1\"".into(),
            ..Q::default()
        };
        let start = Instant::now();
        let e = refused(1, "Catalog.ListNodes", &body("Catalog.ListNodes", "", &q)).await;
        assert!(start.elapsed() <= AT_ONCE + TICK, "{:?}", start.elapsed());
        assert!(e.starts_with(EVALUATOR), "{e}");
        // ruling: M4c-Q126: compiled before the read, so a blocking read is refused at once.
        let q = Q {
            min: 1 << 40,
            wait: Duration::from_secs(30),
            filter: "Nope == 1".into(),
            ..Q::default()
        };
        let start = Instant::now();
        let e = refused(
            1,
            "Catalog.ServiceNodes",
            &body("Catalog.ServiceNodes", "web", &q),
        )
        .await;
        assert!(start.elapsed() <= AT_ONCE + TICK, "{:?}", start.elapsed());
        assert_eq!(e, nope);
        // rpc.md §9.17 s: `PreparedQuery.List` and the Coordinate reads ignore all three.
        for name in ["q-a", "q-b"] {
            let q = PreparedQueryRequest {
                op: "create".into(),
                query: Some(Box::new(PreparedQuery {
                    name: name.into(),
                    service: ServiceQuery {
                        service: "web".into(),
                        ..ServiceQuery::default()
                    },
                    ..PreparedQuery::default()
                })),
                ..PreparedQueryRequest::default()
            };
            rpc(&addr(1), "PreparedQuery.Apply", &enc(&q)).await?;
        }
        for f in ["Name == \"q-a\"", "Nope == 1", "Node =="] {
            let b = enc(&DCSpecificRequest {
                filter: f.into(),
                ..DCSpecificRequest::default()
            });
            let reply = rpc(&addr(1), "PreparedQuery.List", &b).await?;
            let mut names: Vec<String> = de::<IndexedPreparedQueries>(&reply)
                .queries
                .unwrap()
                .into_iter()
                .map(|q| q.name)
                .collect();
            names.sort();
            assert_eq!(names, ["q-a", "q-b"], "{f}");
        }
        for f in ["Node == \"n-a\"", "Nope == 1", "Node =="] {
            let b = enc(&DCSpecificRequest {
                filter: f.into(),
                ..DCSpecificRequest::default()
            });
            rpc(&addr(1), "Coordinate.ListNodes", &b).await?;
            let b = enc(&NodeSpecificRequest {
                node: "n-a".into(),
                filter: f.into(),
                ..NodeSpecificRequest::default()
            });
            rpc(&addr(1), "Coordinate.Node", &b).await?;
        }
        raw.driver.abort();
        Ok(())
    });
    sim.run().unwrap();
}

// req: ARC-6
#[test]
fn filter_limits_refuse_hostile_selectors() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        write_all(1, state()).await?;
        let mut raw = Raw::open(&addr(1)).await?;
        let terms = |n| vec!["Node == \"x\""; n].join(" and ");
        let nested = |n| format!("{}Node == \"x\"{}", "(".repeat(n), ")".repeat(n));
        let regexes = |n| {
            (0..n)
                .map(|i| format!("Node matches \"a{i}\""))
                .collect::<Vec<_>>()
                .join(" or ")
        };
        // kiyome_bexpr::{MAX_TERMS, MAX_DEPTH, MAX_REGEXES}: 256, 64 and 16 are parsed, one
        // more is refused.
        for f in [terms(256), nested(64), regexes(16)] {
            let b = body("Catalog.ListNodes", "", &Q::filter(&f));
            let (error, _) = raw.call("Catalog.ListNodes", &b).await?;
            assert_eq!(error, "", "{}", &f[..40]);
        }
        for f in [terms(257), nested(65), regexes(17)] {
            let b = body("Catalog.ListNodes", "", &Q::filter(&f));
            refused_then_leader(&mut raw, "Catalog.ListNodes", &b, |e| {
                e.starts_with(EVALUATOR) && !e.contains("longer than")
            })
            .await?;
        }
        // ruling: M4c-Q141: over 64 KiB is refused unread, at once.
        let long = format!("{EVALUATOR}filter is longer than 65536 bytes");
        let selector = format!("Node{} == 1", ".a".repeat(512 << 10));
        for f in [selector, "(".repeat(1 << 20)] {
            assert!(f.len() >= 1 << 20);
            let b = body("Catalog.ListNodes", "", &Q::filter(&f));
            let start = Instant::now();
            refused_then_leader(&mut raw, "Catalog.ListNodes", &b, |e| e == long).await?;
            assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        }
        // Exactly 64 KiB is parsed: kiyome-bexpr decides; one byte more is not.
        let exact = |len: usize| {
            let f = format!("Node == \"{}\"", "x".repeat(len - 10));
            assert_eq!(f.len(), len);
            body("Catalog.ListNodes", "", &Q::filter(&f))
        };
        let (error, reply) = raw.call("Catalog.ListNodes", &exact(64 << 10)).await?;
        assert_eq!(error, "");
        assert_eq!(entries("Catalog.ListNodes", &reply), None);
        let b = exact((64 << 10) + 1);
        refused_then_leader(&mut raw, "Catalog.ListNodes", &b, |e| e == long).await?;
        raw.driver.abort();
        Ok(())
    });
    sim.run().unwrap();
}

/// The `Health.NodeChecks` body with `NodeMetaFilters`, a field `NodeSpecificRequest` lacks.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct NodeChecksWithMeta {
    node: String,
    node_meta_filters: BTreeMap<String, String>,
}

/// A body with `ServiceName` alone: every other field left out.
#[derive(Serialize)]
struct ServiceName {
    #[serde(rename = "ServiceName")]
    name: &'static str,
}

/// A tag row of rpc.md §9.17 t: `ServiceTag`, `ServiceTags`, `TagFilter` and the nodes kept.
type TagRow<'a> = (&'a str, &'a [&'a str], bool, Option<Vec<String>>);

/// A `ServiceSpecificRequest` for `web` with the tag fields.
fn tagged(tag: &str, tags: &[&str], tag_filter: bool) -> Vec<u8> {
    enc(&ServiceSpecificRequest {
        service_name: "web".into(),
        service_tag: tag.into(),
        service_tags: (!tags.is_empty()).then(|| strings(tags)),
        tag_filter,
        ..ServiceSpecificRequest::default()
    })
}

/// The service IDs of a `Health.ServiceNodes` reply.
fn instance_ids(reply: &[u8]) -> Vec<String> {
    de::<IndexedCheckServiceNodes>(reply)
        .nodes
        .unwrap_or_default()
        .into_iter()
        .map(|n| n.service.unwrap().id)
        .collect()
}

// req: CAT-003, WIRE-004
#[test]
fn catalog_read_options_follow_section_9_17_t() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        write_all(1, state()).await?;
        // rpc.md §9.17 t; ruling M4c-Q127: every pair must match.
        for (meta, node) in [(vec![("rack", "r1")], "n-a"), (N_B.to_vec(), "n-b")] {
            for (method, arg) in [
                ("Catalog.ListNodes", ""),
                ("Catalog.ServiceNodes", "web"),
                ("Health.ServiceNodes", "web"),
                ("Health.ServiceChecks", "web"),
                ("Health.ChecksInState", "any"),
            ] {
                let q = Q {
                    meta: meta.clone(),
                    ..Q::default()
                };
                let reply = rpc(&addr(1), method, &body(method, arg, &q)).await?;
                let got = entries(method, &reply).unwrap();
                assert!(!got.is_empty(), "{method}");
                assert!(got.iter().all(|e| node_of(e) == node), "{method}: {got:?}");
            }
        }
        // rpc.md §9.17 t: `Health.NodeChecks` ignores it.
        let b = enc(&NodeChecksWithMeta {
            node: "n-a".into(),
            node_meta_filters: pairs(N_B),
        });
        let reply = rpc(&addr(1), "Health.NodeChecks", &b).await?;
        assert_eq!(entries("Health.NodeChecks", &reply).unwrap().len(), 5);

        // rpc.md §9.17 t: the tag rows, alike on both methods.
        let both = Some(strings(&["n-a", "n-b"]));
        let rows: [TagRow<'_>; 8] = [
            ("", &[], false, both.clone()),
            ("a", &[], false, both.clone()),
            ("a", &[], true, Some(strings(&["n-a"]))),
            ("", &["a", "common"], false, both.clone()),
            ("", &["a", "common"], true, Some(strings(&["n-a"]))),
            ("", &["a", "b"], true, None),
            ("", &["common"], true, both.clone()),
            ("A", &[], true, None),
        ];
        for method in ["Catalog.ServiceNodes", "Health.ServiceNodes"] {
            for (tag, tags, filter, want) in &rows {
                let reply = rpc(&addr(1), method, &tagged(tag, tags, *filter)).await?;
                assert_eq!(
                    &entries(method, &reply),
                    want,
                    "{method} {tag:?} {tags:?} {filter}"
                );
            }
        }

        // rpc.md §9.17 t: `HealthFilterType`, left out, 0 to 3.
        let all = strings(&["hf-1", "hf-2", "hf-3"]);
        let reply = rpc(
            &addr(1),
            "Health.ServiceNodes",
            &enc(&ServiceName { name: "hf" }),
        )
        .await?;
        assert_eq!(instance_ids(&reply), all);
        for (kind, want) in [
            (0, all.clone()),
            (1, strings(&["hf-1", "hf-2"])),
            (2, strings(&["hf-1"])),
            (3, all.clone()),
        ] {
            let b = enc(&ServiceSpecificRequest {
                service_name: "hf".into(),
                health_filter_type: kind,
                ..ServiceSpecificRequest::default()
            });
            let reply = rpc(&addr(1), "Health.ServiceNodes", &b).await?;
            assert_eq!(instance_ids(&reply), want, "{kind}");
        }

        // ruling: M4c-Q127: the mesh and peering options answer nil.
        for (connect, ingress, peer) in [(true, false, ""), (false, true, ""), (false, false, "p")]
        {
            let r = ServiceSpecificRequest {
                service_name: "web".into(),
                connect,
                ingress,
                peer_name: peer.into(),
                ..ServiceSpecificRequest::default()
            };
            for method in [
                "Catalog.ServiceNodes",
                "Health.ServiceNodes",
                "Health.ServiceChecks",
            ] {
                let reply = rpc(&addr(1), method, &enc(&r)).await?;
                assert_eq!(entries(method, &reply), None, "{method}");
            }
        }

        // rpc.md §9.17 t: an unknown state is nil, no error.
        let reply = rpc(
            &addr(1),
            "Health.ChecksInState",
            &body("Health.ChecksInState", "bogus", &Q::default()),
        )
        .await?;
        assert_eq!(entries("Health.ChecksInState", &reply), None);
        Ok(())
    });
    sim.run().unwrap();
}

/// rpc.md §9.17 u: the nodes in registration order with their `Vec[0]`, `None` for no
/// coordinate.
const U_NODES: [(&str, Option<f64>); 6] = [
    ("u-far", Some(2.0)),
    ("u-b", Some(0.75)),
    ("u-c", None),
    ("u-src", Some(0.5)),
    ("u-a", Some(0.25)),
    ("u-0", None),
];

// req: CAT-003, WIRE-004
#[test]
fn near_sorts_by_coordinate_distance() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
        for (i, (node, x)) in U_NODES.iter().enumerate() {
            let address = format!("192.0.2.{}", i + 10);
            let r = register(
                node,
                &address,
                &[],
                Some(service("u-svc", "u-svc", &[])),
                vec![check("u-chk", "u-svc", "passing")],
            );
            assert_eq!(rpc(&addr(leader), "Catalog.Register", &r).await?, EMPTY_MAP);
            let Some(x) = x else { continue };
            // rpc.md §9.17 u: the other components 0, `Error` 1.5, `Height` 0.0001.
            let mut vec = vec![0.0; 8];
            vec[0] = *x;
            let coord = CoordinateCoordinate {
                vec: Some(vec),
                error: 1.5,
                adjustment: 0.0,
                height: 0.0001,
            };
            // A plain `Server` runs no batch loop: the batch entry itself (server.md §8.1).
            c.propose(&[leader], coordinate_batch(&[(*node, coord)]))
                .await?;
        }
        c.converged(&c.all()).await?;
        let near = strings(&["u-src", "u-a", "u-b", "u-far", "u-0", "u-c"]);
        let by_name = strings(&["u-0", "u-a", "u-b", "u-c", "u-far", "u-src"]);
        let methods = [
            ("Catalog.ListNodes", ""),
            ("Catalog.ServiceNodes", "u-svc"),
            ("Health.ServiceNodes", "u-svc"),
            ("Health.ServiceChecks", "u-svc"),
            ("Health.ChecksInState", "any"),
        ];
        let order = |method: &str, reply: &[u8]| -> Vec<String> {
            entries(method, reply)
                .unwrap()
                .iter()
                .map(|e| node_of(e).to_owned())
                .collect()
        };
        // rpc.md §9.17 u, http-api.md §7.7; ruling M4c-Q128.
        for (method, arg) in methods {
            for (source, want) in [("u-src", &near), ("nobody", &by_name), ("", &by_name)] {
                let q = Q {
                    source,
                    ..Q::default()
                };
                for _ in 0..3 {
                    let reply = rpc(&addr(leader), method, &body(method, arg, &q)).await?;
                    assert_eq!(&order(method, &reply), want, "{method} {source:?}");
                }
            }
            // rpc.md §9.17 u: a stale read on a follower gives the leader's order.
            let q = Q {
                source: "u-src",
                stale: true,
                ..Q::default()
            };
            let reply = rpc(&addr(follower), method, &body(method, arg, &q)).await?;
            assert_eq!(order(method, &reply), near, "{method} stale");
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// Runs `test` on the leading server of datacenter `unsu-ref`.
fn on_reference<T: Future<Output = Result> + 'static>(test: impl FnOnce(Server) -> T + 'static) {
    let mut sim = sim(60);
    let opts = Opts {
        hcl: "datacenter = \"unsu-ref\"".into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        up(&c).await?;
        test(c.server(1).unwrap()).await
    });
    sim.run().unwrap();
}

async fn called<T: DeserializeOwned>(
    s: &Server,
    request: Request,
) -> std::result::Result<T, String> {
    let client = "192.0.2.9:40000".parse().unwrap();
    s.call(request, client).await?.decode(&Permit::default())
}

/// Registers `more` on `node`, in the form of `PUT /v1/catalog/register`.
async fn put(s: &Server, node: &str, more: Value) -> std::result::Result<(), String> {
    let mut r: RegisterRequest = serde_json::from_value(more).unwrap();
    r.node = node.into();
    r.address = "192.0.2.1".into();
    called::<IgnoredAny>(s, Request::CatalogRegister(Box::new(r)))
        .await
        .map(drop)
}

/// `node`, its services and its checks, as `Catalog.NodeServices` and `Health.NodeChecks` answer.
async fn stored(s: &Server, node: &str) -> (Option<Node>, Vec<NodeService>, Vec<HealthCheck>) {
    let r = NodeSpecificRequest {
        node: node.into(),
        ..NodeSpecificRequest::default()
    };
    let got = called::<IndexedNodeServices>(s, Request::CatalogNodeServices(Box::new(r.clone())));
    let (node, services) = got
        .await
        .unwrap()
        .node_services
        .map_or((None, None), |n| (n.node.map(|n| *n), n.services));
    let services = services
        .into_iter()
        .flatten()
        .filter_map(|(_, s)| s)
        .collect();
    let checks = called::<IndexedHealthChecks>(s, Request::HealthNodeChecks(Box::new(r)));
    let checks = checks.await.unwrap().health_checks.unwrap_or_default();
    (node, services, checks)
}

/// The one service of `node`.
async fn stored_service(s: &Server, node: &str) -> NodeService {
    let (_, mut services, _) = stored(s, node).await;
    assert_eq!(services.len(), 1, "{node}");
    services.remove(0)
}

fn weights(passing: i64, warning: i64) -> Weights {
    Weights { passing, warning }
}

// req: CAT-001, WIRE-004
#[test]
fn a_registration_stores_the_recorded_defaults() {
    on_reference(async |s| {
        // http-api.md §9.14, `f12`
        let service = json!({"Service": "web"});
        let bare = json!({"Service": service, "Check": {"Name": "c"}});
        put(&s, "one", bare.clone()).await?;
        put(
            &s,
            "list",
            json!({"Service": service, "Checks": [{"Name": "c"}]}),
        )
        .await?;
        for name in ["one", "list"] {
            let (node, services, checks) = stored(&s, name).await;
            let node = node.unwrap();
            assert_eq!(node.datacenter, "unsu-ref");
            assert_eq!((node.meta, node.tagged_addresses), (None, None));
            let want = NodeService {
                id: "web".into(),
                service: "web".into(),
                weights: Some(Box::new(weights(1, 1))),
                create_index: services[0].create_index,
                modify_index: services[0].modify_index,
                ..NodeService::default()
            };
            assert_eq!(services, [want]);
            let want = HealthCheck {
                node: name.into(),
                check_id: "c".into(),
                name: "c".into(),
                status: "critical".into(),
                create_index: checks[0].create_index,
                modify_index: checks[0].modify_index,
                ..HealthCheck::default()
            };
            assert_eq!(checks, [want]);
        }
        let mut empty = bare;
        empty["NodeMeta"] = json!({});
        put(&s, "empty", empty).await?;
        let node = stored(&s, "empty").await.0.unwrap();
        assert_eq!((node.meta, node.tagged_addresses), (Some([].into()), None));
        // http-api.md §9.20
        let service = json!({"Service": "s", "Proxy": {"LocalServicePorts": []}});
        put(&s, "ports", json!({"Service": service})).await?;
        let proxy = stored_service(&s, "ports").await.proxy;
        assert_eq!(proxy, ConnectProxyConfig::default());
        // What is sent is kept: a `CheckID` alone has no `Name` (§9.14, `reads`).
        put(
            &s,
            "id",
            json!({"Check": {"CheckID": "id", "Status": "passing"}}),
        )
        .await?;
        let check = stored(&s, "id").await.2.remove(0);
        let got = (check.check_id, check.name, check.status);
        assert_eq!(got, ("id".into(), String::new(), "passing".into()));
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn a_node_names_the_datacenter_of_the_server() {
    on_reference(async |s| {
        // http-api.md §9.14
        put(&s, "called", json!({"Datacenter": "unsu-ref"})).await?;
        let mut r = RegisterRequest {
            node: "sent".into(),
            address: "192.0.2.1".into(),
            ..RegisterRequest::default()
        };
        rpc(&addr(1), "Catalog.Register", &enc(&r)).await?;
        for node in ["called", "sent"] {
            let node = stored(&s, node).await.0.unwrap();
            assert_eq!(node.datacenter, "unsu-ref");
        }
        r.datacenter = "nope".into();
        let e = refused(1, "Catalog.Register", &enc(&r)).await;
        assert_eq!(e, "No path to datacenter");
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn weights_of_nothing_are_one_and_one() {
    on_reference(async |s| {
        // http-api.md §9.20
        for (sent, want) in [
            (Value::Null, weights(1, 1)),
            (json!({}), weights(1, 1)),
            (json!({"Passing": 0, "Warning": 0}), weights(1, 1)),
            (json!({"Passing": 3}), weights(3, 0)),
        ] {
            let service = json!({"Service": "s", "Weights": sent});
            put(&s, "n", json!({"Service": service})).await?;
            let got = stored_service(&s, "n").await.weights;
            assert_eq!(got.as_deref(), Some(&want), "{sent}");
        }
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn indexes_in_a_request_count_for_nothing() {
    on_reference(async |s| {
        // http-api.md §9.20
        put(&s, "before", json!({})).await?;
        let before = stored(&s, "before").await.0.unwrap().modify_index;
        let body = json!({
            "CreateIndex": 1, "ModifyIndex": 1,
            "Service": {"Service": "s", "CreateIndex": 1, "ModifyIndex": 1},
            "Check": {"Name": "c", "CreateIndex": 1, "ModifyIndex": 1},
        });
        put(&s, "n", body).await?;
        let (node, services, checks) = stored(&s, "n").await;
        let node = node.unwrap();
        let write = node.modify_index;
        assert!(write > before.max(1), "{write}");
        for got in [
            (node.create_index, node.modify_index),
            (services[0].create_index, services[0].modify_index),
            (checks[0].create_index, checks[0].modify_index),
        ] {
            assert_eq!(got, (write, write));
        }
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn service_nodes_answer_empty_not_nil() {
    on_reference(async |s| {
        // http-api.md §9.4, §9.14: `Catalog.ServiceNodes` alone.
        put(&s, "n", json!({"Service": {"Service": "s"}})).await?;
        let r = ServiceSpecificRequest {
            service_name: "s".into(),
            ..ServiceSpecificRequest::default()
        };
        let got = rpc(&addr(1), "Catalog.ServiceNodes", &enc(&r)).await?;
        let node = de::<IndexedServiceNodes>(&got)
            .service_nodes
            .unwrap()
            .remove(0);
        assert_eq!(node.service_tags, Some(vec![]));
        assert_eq!(node.service_meta, Some([].into()));
        let service = stored_service(&s, "n").await;
        assert_eq!((service.tags, service.meta), (None, None));
        let got = rpc(&addr(1), "Health.ServiceNodes", &enc(&r)).await?;
        let node = de::<IndexedCheckServiceNodes>(&got)
            .nodes
            .unwrap()
            .remove(0);
        let service = node.service.unwrap();
        assert_eq!((service.tags, service.meta), (None, None));
        Ok(())
    });
}

// req: CAT-001, DNS-001 (ruling M9-Q4)
#[test]
fn service_nodes_are_found_by_their_address() {
    on_reference(async |s| {
        let own = |id: &str, address: &str| json!({"Service": {"ID": id, "Service": id, "Address": address}});
        // Registered in another order than that of dns.md §24.
        put(&s, "b", own("one", "192.0.2.7")).await?;
        put(&s, "a", own("two", "192.0.2.7")).await?;
        put(&s, "a", own("six", "2001:DB8::7")).await?;
        put(&s, "a", own("host", "a.example.com")).await?;
        // agent.md §10.1: no `ServiceName`.
        let at = |address: &str| ServiceSpecificRequest {
            service_address: address.into(),
            allow_stale: true,
            ..ServiceSpecificRequest::default()
        };
        for (address, want) in [
            ("192.0.2.7", vec!["two", "one"]),
            ("2001:db8::7", vec!["six"]),
            ("a.example.com", vec!["host"]),
            // That of the node.
            ("192.0.2.1", vec![]),
            ("192.0.2.8", vec![]),
        ] {
            let request = Request::CatalogServiceNodes(Box::new(at(address)));
            let found: IndexedServiceNodes = called(&s, request).await?;
            let found = found.service_nodes.unwrap_or_default();
            let ids: Vec<_> = found.into_iter().map(|n| n.service_id).collect();
            assert_eq!(ids, want, "{address}");
        }
        let index = |s: &Server| s.reader().snapshot().index();
        let blocked = ServiceSpecificRequest {
            min_query_index: index(&s),
            max_query_time: nanos(Duration::from_secs(30)),
            ..at("192.0.2.8")
        };
        let request = Request::CatalogServiceNodes(Box::new(blocked));
        let write = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            put(&s, "c", own("new", "192.0.2.8")).await
        };
        let start = Instant::now();
        let (found, written) = tokio::join!(called::<IndexedServiceNodes>(&s, request), write);
        written?;
        assert_eq!(found?.service_nodes.map(|n| n.len()), Some(1));
        assert!(start.elapsed() < Duration::from_secs(2));
        Ok(())
    });
}

/// Asserts that `more` on `node` is refused with `text`, and that nothing is stored.
async fn refuses(s: &Server, node: &str, more: Value, text: &str) {
    let sent = more.to_string();
    assert_eq!(put(s, node, more).await, Err(text.to_owned()), "{sent}");
    assert_eq!(stored(s, node).await, (None, vec![], vec![]), "{sent}");
}

// req: CAT-001, WIRE-004
#[test]
fn a_check_without_a_name_is_refused() {
    on_reference(async |s| {
        // http-api.md §9.14, `reads`
        let text = "failed inserting check on node \"h2\": failed health check lookup: \
                    index error: object is missing a value for this index";
        for more in [
            json!({"Check": {"Status": "passing"}}),
            json!({"Check": {"Name": "", "CheckID": ""}}),
            json!({"Checks": [{"Name": "a"}, {"Output": "o"}]}),
            json!({"Service": {"Service": "s"}, "Check": {"ServiceID": "s"}}),
        ] {
            refuses(&s, "h2", more, text).await;
        }
        // The `CheckID` is there before the text is made.
        let more = json!({"Check": {"Name": "c", "ServiceID": "none"}});
        let text = "Unknown service ID 'none' for check ID 'c'";
        refuses(&s, "h13", more, text).await;
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn a_check_of_another_node_is_refused() {
    on_reference(async |s| {
        // http-api.md §9.14 `reads`, §9.24 `w12`
        for other in ["other", "h12 "] {
            let text =
                format!("Node '{other}' for check 'c' doesn't match register request node 'h12'");
            let check = json!({"Name": "c", "Node": other});
            refuses(&s, "h12", json!({"Check": check}), &text).await;
            refuses(&s, "h12", json!({"Checks": [{"Name": "a"}, check]}), &text).await;
        }
        for (node, sent, want) in [
            ("h12", "", "h12"),
            ("h12", "H12", "H12"),
            ("ä1", "Ä1", "Ä1"),
        ] {
            let check = json!({"Name": "c", "Node": sent});
            for more in [json!({"Check": check}), json!({"Checks": [check]})] {
                put(&s, node, more).await?;
                let checks = stored(&s, node).await.2;
                assert_eq!(checks.len(), 1);
                assert_eq!(checks[0].node, want);
            }
        }
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn peers_are_refused() {
    on_reference(async |s| {
        // http-api.md §9.20
        for more in [
            json!({"PeerName": "p"}),
            json!({"Service": {"Service": "s", "PeerName": "p"}}),
            json!({"Check": {"Name": "c", "PeerName": "p"}}),
            json!({"Checks": [{"Name": "c"}, {"Name": "d", "PeerName": "p"}]}),
        ] {
            let text = "cannot register requests with PeerName in them";
            refuses(&s, "n", more, text).await;
        }
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn a_node_id_is_a_uuid() {
    on_reference(async |s| {
        // http-api.md §9.20, `w20`
        let length = "Bad node ID: uuid string is wrong length";
        let format = "Bad node ID: uuid is improperly formatted";
        for (id, text) in [
            ("x", length),
            ("abcdef01-2345-4678-9abc-def01234567", length),
            ("abcdef01-2345-4678-9abc-def0123456780", length),
            ("abcdef01234546789abcdef012345678", length),
            ("{abcdef01-2345-4678-9abc-def012345678}", length),
            ("gggggggggggggggggggggggggggggggggggg", format),
            ("abcdef0123454678-9abc-def012345678--", format),
            (
                "abcdef01-2345-4678-9abc-def01234567g",
                "Bad node ID: encoding/hex: invalid byte: U+0067 'g'",
            ),
        ] {
            refuses(&s, "n", json!({ "ID": id }), text).await;
        }
        for id in [
            "",
            "ABCDEF01-2345-4678-9ABC-DEF012345678",
            "abcdef01-2345-4678-9abc-def012345678",
            "aBCDEF01-2345-4678-9abc-def012345010",
        ] {
            put(&s, "same", json!({ "ID": id })).await?;
            assert_eq!(stored(&s, "same").await.0.unwrap().id, id);
        }
        // Another node with the same ID in capitals: a rename.
        let id = "ABCDEF01-2345-4678-9ABC-DEF012345010";
        put(&s, "other", json!({ "ID": id })).await?;
        assert_eq!(stored(&s, "same").await.0, None);
        assert_eq!(stored(&s, "other").await.0.unwrap().id, id);
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn a_native_service_needs_a_port() {
    on_reference(async |s| {
        // http-api.md §9.20
        let native = json!({"Service": "s", "Connect": {"Native": true}});
        let text = "1 error occurred:\n\t* Port or SocketPath must be set for a Connect native \
                    service.\n\n";
        refuses(&s, "none", json!({"Service": native}), text).await;
        for (key, value) in [("Port", json!(1)), ("SocketPath", json!("/s"))] {
            let mut service = native.clone();
            service[key] = value;
            put(&s, key, json!({"Service": service})).await?;
            let got = stored_service(&s, key).await;
            assert!(got.connect.native);
            // ruling: M5-Q25: no address `consul-virtual`.
            assert_eq!(got.tagged_addresses, None);
        }
        Ok(())
    });
}

/// An entry of `Ports`.
fn port(name: &str, port: i64, default: bool) -> Value {
    json!({"Default": default, "Name": name, "Port": port})
}

/// The text of a registration with one fault.
fn one(text: &str) -> String {
    format!("1 error occurred:\n\t* {text}\n\n")
}

/// The text of a registration with two faults.
fn two(a: &str, b: &str) -> String {
    format!("2 errors occurred:\n\t* {a}\n\t* {b}\n\n")
}

// req: CAT-001, WIRE-004
#[test]
fn ports_are_checked() {
    on_reference(async |s| {
        // http-api.md §9.20, `w14` and `w16`
        let (a, b) = (port("a", 80, true), port("b", 81, false));
        for (i, (service, want)) in [
            (json!({"Ports": [a]}), 80),
            (json!({"Ports": [b, a]}), 80),
            (
                json!({"Ports": [port("a", 70000, true), port("A", 80, false)]}),
                70000,
            ),
            (json!({"Ports": [], "Port": 70}), 70),
        ]
        .into_iter()
        .enumerate()
        {
            let node = format!("n{i}");
            let mut service = service;
            service["Service"] = "s".into();
            put(&s, &node, json!({"Service": service})).await?;
            let got = stored_service(&s, &node).await;
            assert_eq!(got.port, want, "{service}");
            assert_eq!(serde_json::to_value(got.ports)?, service["Ports"]);
        }
        for (service, text) in [
            (json!({"Ports": [null]}), "Ports.Name cannot be empty"),
            (
                json!({"Ports": [{"Port": 80, "Default": true}]}),
                "Ports.Name cannot be empty",
            ),
            (
                json!({"Ports": [{"Name": "a", "Default": true}]}),
                "Ports.Port must be greater than zero",
            ),
            (
                json!({"Ports": [a, port("a", 81, false)]}),
                "Ports.Name \"a\" has to be unique",
            ),
            (
                json!({"Ports": [a, port("b", 81, true)]}),
                "Only one port can be marked as default",
            ),
            (
                json!({"Ports": [b]}),
                "One of the Ports must be marked as Default",
            ),
            (
                json!({"Ports": [b, port("a", 80, false)]}),
                "One of the Ports must be marked as Default",
            ),
            (
                json!({"Ports": [a], "Port": 70}),
                "Cannot set both Port and Ports",
            ),
            (
                json!({"Ports": [b, a], "Port": 80}),
                "Cannot set both Port and Ports",
            ),
            (
                json!({"Ports": [a, b], "Port": 81}),
                "Cannot set both Port and Ports",
            ),
        ] {
            let mut service = service;
            service["Service"] = "s".into();
            refuses(&s, "n", json!({"Service": service}), &one(text)).await;
        }
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn several_faults_of_ports_are_one_text() {
    on_reference(async |s| {
        // http-api.md §9.20, `w16`
        let (a, b) = (port("a", 80, true), port("b", 81, false));
        for (ports, text) in [
            (json!([b]), "One of the Ports must be marked as Default"),
            (
                json!([a, port("a", 81, true)]),
                "Ports.Name \"a\" has to be unique",
            ),
            (
                json!([a, port("b", 81, true)]),
                "Only one port can be marked as default",
            ),
            (json!([a, {"Port": 81}]), "Ports.Name cannot be empty"),
            (
                json!([a, {"Name": "b"}]),
                "Ports.Port must be greater than zero",
            ),
        ] {
            let service = json!({"Service": "s", "Port": 80, "Ports": ports});
            let text = two("Cannot set both Port and Ports", text);
            refuses(&s, "n", json!({"Service": service}), &text).await;
        }
        // On the RPC port, with a nil entry.
        let r = RegisterRequest {
            node: "n".into(),
            address: "192.0.2.1".into(),
            service: Some(Box::new(NodeService {
                service: "s".into(),
                port: 80,
                ports: Opaque::Array(vec![Opaque::Nil]),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        };
        let got = refused(1, "Catalog.Register", &enc(&r)).await;
        let text = two(
            "Cannot set both Port and Ports",
            "Ports.Name cannot be empty",
        );
        assert_eq!(got, text);
        // unsu text; over `0x04` any value can come.
        let text = one("Ports is not a list of ports");
        refuses(
            &s,
            "n",
            json!({"Service": {"Service": "s", "Ports": "80"}}),
            &text,
        )
        .await;
        // None of the rules for the ports of the proxied service.
        for sent in [json!([a, a]), json!([b]), json!([port("", 0, false)])] {
            let proxy = json!({"LocalServicePort": 70, "LocalServicePorts": sent});
            let service = json!({"Service": "s", "Proxy": proxy});
            put(&s, "local", json!({"Service": service})).await?;
            let got = stored_service(&s, "local").await;
            assert_eq!((got.port, got.proxy.local_service_port), (0, 70));
            assert_eq!(serde_json::to_value(got.proxy.local_service_ports)?, sent);
        }
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn a_connect_proxy_needs_a_port_and_a_destination() {
    on_reference(async |s| {
        // http-api.md §9.20, `w16`
        let ports = json!([{"Name": "a", "Port": 80, "Default": true}]);
        let proxy = |to: &str, key: &str, value: &Value| {
            let proxy = json!({"DestinationServiceName": to});
            let mut service = json!({"Service": "s", "Kind": "connect-proxy", "Proxy": proxy});
            service[key] = value.clone();
            json!({"Service": service})
        };
        let (no_ports, no_port, no_destination) = (
            "Ports cannot be set for a connect-proxy",
            "Port or SocketPath must be set for a connect-proxy",
            "Proxy.DestinationServiceName must be non-empty for Connect proxy services",
        );
        let mut with_port = proxy("x", "Ports", &ports);
        with_port["Service"]["Port"] = 80.into();
        for (sent, text) in [
            (proxy("x", "Port", &json!(0)), one(no_port)),
            (proxy("x", "Ports", &json!([])), one(no_port)),
            (proxy("x", "Ports", &ports), two(no_ports, no_port)),
            (with_port, one(no_ports)),
            (proxy("", "Port", &json!(0)), two(no_port, no_destination)),
            (proxy("", "Port", &json!(1)), one(no_destination)),
        ] {
            refuses(&s, "n", sent, &text).await;
        }
        for (key, value, port) in [("SocketPath", json!("/s"), 0), ("Port", json!(1), 1)] {
            put(&s, key, proxy("x", key, &value)).await?;
            assert_eq!(stored_service(&s, key).await.port, port);
        }
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn an_agent_that_repeats_its_ports_changes_nothing() {
    on_reference(async |s| {
        // http-api.md §9.20, `w16`: about once a minute, with `Port` 0.
        let r = RegisterRequest {
            datacenter: "unsu-ref".into(),
            id: "00000000-0000-4000-8000-000000000004".into(),
            node: "client-1".into(),
            address: "192.0.2.31".into(),
            skip_node_update: true,
            service: Some(Box::new(NodeService {
                id: "client-two".into(),
                service: "client-two".into(),
                ports: serde_json::from_value(json!([
                    {"Default": false, "Name": "b", "Port": 81},
                    {"Default": true, "Name": "a", "Port": 80}
                ]))?,
                weights: Some(Box::new(Weights {
                    passing: 1,
                    warning: 1,
                })),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        };
        let index = || s.reader().snapshot().table_index_for(&[Table::Services]);
        rpc(&addr(1), "Catalog.Register", &enc(&r)).await?;
        let (first, at) = (stored_service(&s, "client-1").await, index());
        assert_eq!(first.port, 80);
        rpc(&addr(1), "Catalog.Register", &enc(&r)).await?;
        assert_eq!(stored_service(&s, "client-1").await, first);
        assert_eq!(index(), at);
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn a_registration_is_refused_as_recorded() {
    on_reference(async |s| {
        // http-api.md §9.20; 4 services are good
        let log = w17("\n== 3. ", "\n== 4. ");
        let (mut refusals, mut good, mut more) = (0, 0, "");
        for line in log.lines().skip(1) {
            if let Some(line) = line.strip_prefix("  ").filter(|l| l.starts_with('"')) {
                more = line;
            }
            let Some(answer) = line.strip_prefix("    0x04 register: Error ") else {
                continue;
            };
            let (text, result) = answer.rsplit_once("; ").unwrap();
            let text: String = serde_json::from_str(text).unwrap();
            let service: Value = serde_json::from_str(&format!(r#"{{"Service":"s",{more}}}"#))?;
            // The HTTP API's way, then the RPC port's.
            let more = json!({"Service": service});
            let r = json!({"Node": "wire", "Address": "192.0.2.1", "Service": service});
            if text.is_empty() {
                put(&s, "called", more).await?;
                rpc(&addr(1), "Catalog.Register", &enc(&r)).await?;
                let want: Value = serde_json::from_str(result.strip_prefix("stored ").unwrap())?;
                for node in ["called", "wire"] {
                    let got = stored_service(&s, node).await;
                    assert_eq!(got.port, want["Port"], "{service}");
                    assert_eq!(serde_json::to_value(&got.ports)?, want["Ports"]);
                    let sidecar = got.connect.sidecar_service.is_some();
                    assert_eq!(sidecar, !want["SidecarService"].is_null(), "{service}");
                }
                good += 1;
            } else {
                assert_eq!(result, "not stored");
                refuses(&s, "n", more, &text).await;
                let got = refused(1, "Catalog.Register", &enc(&r)).await;
                assert_eq!(got, text, "{service}");
                assert_eq!(stored(&s, "wire").await.0, None, "{service}");
                refusals += 1;
            }
            let gone = json!({"Node": "wire"});
            rpc(&addr(1), "Catalog.Deregister", &enc(&gone)).await?;
        }
        assert_eq!((refusals, good), (22, 4));
        Ok(())
    });
}

// req: CAT-001, WIRE-004
#[test]
fn a_deregistration_on_the_rpc_port_is_as_recorded() {
    on_reference(async |s| {
        // http-api.md §9.14
        let list = |ids: Vec<String>| {
            let ids: Vec<_> = ids.iter().map(|id| format!("'{id}'")).collect();
            format!("[{}]", ids.join(", "))
        };
        let (mut sent, mut seen, mut nil) = ("", 0, 0);
        for line in w17("== 1. ", "\n== 2. ").lines().skip(1) {
            let Some(answer) = line.strip_prefix("      0x04: Error ") else {
                sent = &line[..=line.find("}: ").unwrap()];
                continue;
            };
            let (text, left) = answer.split_once(" {}; ").unwrap();
            let text: String = serde_json::from_str(text)?;
            let checks = json!([{"Name": "nc"}, {"Name": "sc", "ServiceID": "s"}]);
            put(
                &s,
                "n",
                json!({"Service": {"Service": "s"}, "Checks": checks}),
            )
            .await?;
            let body = enc(&serde_json::from_str::<Value>(sent)?);
            let got = match rpc(&addr(1), "Catalog.Deregister", &body).await {
                Err(CallError::Remote(e)) => e,
                other => other.map(|_| String::new())?,
            };
            seen += 1;
            let mut left = left;
            if got.starts_with("codec.decoder: ") {
                // unsu's codec has other words for a wrong type, and nil is one for a text: that
                // is refused where Consul has it as absent.
                if !text.starts_with("codec.decoder: ") {
                    assert!(sent.contains(":null}"), "{sent}: {got}");
                    nil += 1;
                }
                left = "node, services ['s'], checks ['nc', 'sc']";
            } else {
                assert_eq!(got, text, "{sent}");
            }
            let (node, services, checks) = stored(&s, "n").await;
            let got = if node.is_some() {
                let services = list(services.into_iter().map(|s| s.id).collect());
                let checks = list(checks.into_iter().map(|c| c.check_id).collect());
                format!("node, services {services}, checks {checks}")
            } else {
                "node gone".to_owned()
            };
            assert_eq!(got, left, "{sent}");
        }
        assert_eq!((seen, nil), (47, 5));
        Ok(())
    });
}

// req: CAT-001, SNAP-001, WIRE-004
#[test]
fn the_fields_of_a_sidecar_and_an_upstream_are_kept() {
    on_reference(async |s| {
        // http-api.md §9.20, `w15`
        let ai = json!({
            "Agent": null,
            "InferenceModel": {"Defaults": null, "Path": "", "Protocol": ""},
            "MCPServer": {"Path": "", "ProtocolVersion": "", "Transport": ""},
            "Role": ""
        });
        let sent = [
            ("/Connect/SidecarService/Check/TCPUseTLS", json!(true)),
            (
                "/Connect/SidecarService/Ports",
                json!([port("a", 80, true)]),
            ),
            ("/Connect/SidecarService/AI", ai),
            ("/Proxy/Upstreams/0/DestinationPort", json!("v")),
        ];
        let service = json!({
            "Service": "s",
            "Connect": {"SidecarService": {
                "Check": {"TCPUseTLS": true}, "Ports": sent[1].1, "AI": sent[2].1
            }},
            "Proxy": {"Upstreams": [{"DestinationPort": "v"}]}
        });
        let r = json!({"Node": "wire", "Address": "192.0.2.1", "Service": service});
        rpc(&addr(1), "Catalog.Register", &enc(&r)).await?;
        put(&s, "json", json!({"Service": service})).await?;
        let check = async || {
            for node in ["wire", "json"] {
                let got = serde_json::to_value(stored_service(&s, node).await).unwrap();
                for (path, want) in &sent {
                    assert_eq!(got.pointer(path), Some(want), "{node} {path}");
                }
            }
        };
        check().await;
        // rpc.md §6: 0 saves, 1 restores.
        let save = snapshot_header(0, false, "unsu-ref");
        let (_, archive) = snapshot_call(&addr(1), &save, None, false).await?;
        for node in ["wire", "json"] {
            let r = json!({"Node": node});
            rpc(&addr(1), "Catalog.Deregister", &enc(&r)).await?;
            assert_eq!(stored(&s, node).await.0, None);
        }
        let restore = snapshot_header(1, false, "unsu-ref");
        let (reply, _) = snapshot_call(&addr(1), &restore, Some(&archive), true).await?;
        assert_eq!(reply.error, "");
        check().await;
        Ok(())
    });
}

// req: CAT-001, ARC-6
#[test]
fn a_registration_that_would_grow_too_large_is_refused() {
    on_reference(async |s| {
        let request = |node: usize, checks: Vec<HealthCheck>| RegisterRequest {
            node: "n".repeat(node),
            address: "192.0.2.1".into(),
            checks: Some(checks),
            ..RegisterRequest::default()
        };
        let named = |i: usize| HealthCheck {
            name: format!("c{i}"),
            ..HealthCheck::default()
        };
        let long = |i: usize| HealthCheck {
            name: format!("{i:04096}"),
            ..HealthCheck::default()
        };
        let index = s.reader().snapshot().table_index_for(&[Table::Nodes]);
        // Each name again as an ID.
        let r = request(1, (0..600).map(long).collect());
        let body = enc(&r);
        // Refused for what it becomes, not for what it is.
        assert!(body.len() + 1 < MAX_ENTRY, "{}", body.len());
        let sent = refused(1, "Catalog.Register", &body).await;
        assert_eq!(sent, REQUEST_TOO_LARGE);
        let got = called::<IgnoredAny>(&s, Request::CatalogRegister(Box::new(r))).await;
        assert_eq!(got.map(drop), Err(REQUEST_TOO_LARGE.to_owned()));
        // The name of the node in each check, 10 MB: an empty one is one byte on the wire.
        let checks = vec![json!({}); 20_000];
        let r = json!({"Node": "n".repeat(512), "Address": "192.0.2.1", "Checks": checks});
        let sent = refused(1, "Catalog.Register", &enc(&r)).await;
        assert_eq!(sent, REQUEST_TOO_LARGE);
        // An entry of the largest size, before its check gets a status.
        let notes = |len: usize| {
            enc(&request(
                1,
                vec![HealthCheck {
                    notes: "x".repeat(len),
                    ..named(0)
                }],
            ))
        };
        let over = notes(3 << 20).len() - (3 << 20);
        let body = notes(MAX_ENTRY - 1 - over - "nc0".len());
        assert_eq!(body.len() + 1 + "nc0".len(), MAX_ENTRY);
        let sent = refused(1, "Catalog.Register", &body).await;
        assert_eq!(sent, REQUEST_TOO_LARGE);
        let now = s.reader().snapshot().table_index_for(&[Table::Nodes]);
        assert_eq!(now, index);
        // A long name alone is no reason.
        let r = request(512, (0..20).map(named).collect());
        let name = r.node.clone();
        rpc(&addr(1), "Catalog.Register", &enc(&r)).await?;
        assert_eq!(stored(&s, &name).await.2.len(), 20);
        Ok(())
    });
}

/// An object with the given name in a registration, and in a transaction.
type Make<'a> = &'a dyn Fn(&str) -> (Value, Value);

// req: CAT-001, TXN-001, ARC-6
#[test]
fn names_in_the_catalog_are_limited() {
    on_reference(async |s| {
        // ruling: M5-Q67
        let request = |r: Value| -> RegisterRequest {
            let mut full = json!({"Node": "n", "Address": "192.0.2.1"});
            full.as_object_mut()
                .unwrap()
                .extend(r.as_object().unwrap().clone());
            serde_json::from_value(full).unwrap()
        };
        let txn_of = |kind: &str, mut op: Value| {
            op["Verb"] = json!("set");
            json!({"Ops": [{"KV": null}, {kind: op}]})
        };
        put(&s, "n", json!({"Service": {"Service": "s"}})).await?;
        // What has the name, and [`Make`].
        let named: [(&str, usize, Make<'_>); 5] = [
            ("name of the node", 512, &|name| {
                let node = json!({"Node": name, "Address": "192.0.2.1"});
                (node.clone(), txn_of("Node", json!({ "Node": node })))
            }),
            ("ID of the service", 512, &|id| {
                let service = json!({"Service": "s", "ID": id});
                let op = json!({"Node": "n", "Service": service});
                (json!({ "Service": service }), txn_of("Service", op))
            }),
            ("name of the service", 512, &|name| {
                let service = json!({"Service": name, "ID": "s1"});
                let op = json!({"Node": "n", "Service": service});
                (json!({ "Service": service }), txn_of("Service", op))
            }),
            ("ID of the check", 4096, &|id| {
                let check = json!({"Node": "n", "Name": "c", "CheckID": id});
                (
                    json!({"Checks": [{"Name": "c"}, check]}),
                    txn_of("Check", json!({ "Check": check })),
                )
            }),
            ("name of the check", 4096, &|name| {
                let check = json!({"Node": "n", "Name": name, "CheckID": "c1"});
                (
                    json!({ "Check": check }),
                    txn_of("Check", json!({ "Check": check })),
                )
            }),
        ];
        for (what, most, make) in named {
            let over = most + 1;
            let text = format!("the {what} has {over} bytes, at most {most} are allowed");
            let (registration, txn) = make(&"x".repeat(over));
            let index = s.reader().snapshot().index();
            let r = request(registration);
            assert_eq!(refused(1, "Catalog.Register", &enc(&r)).await, text);
            let got = called::<IgnoredAny>(&s, Request::CatalogRegister(Box::new(r))).await;
            assert_eq!(got.map(drop), Err(text.clone()));
            let answer: TxnResponse = de(&rpc(&addr(1), "Txn.Apply", &enc(&txn)).await?);
            let errors = answer.errors.unwrap();
            assert_eq!(
                (errors.len(), errors[0].op_index, &errors[0].what),
                (1, 1, &text)
            );
            assert_eq!(s.reader().snapshot().index(), index);

            let (registration, txn) = make(&"x".repeat(most));
            rpc(&addr(1), "Catalog.Register", &enc(&request(registration))).await?;
            let answer: TxnResponse = de(&rpc(&addr(1), "Txn.Apply", &enc(&txn)).await?);
            assert_eq!(answer.errors, None, "{what}");
        }
        // The state takes what a snapshot or a log has, and the other verbs still reach it.
        let long = "y".repeat(5000);
        let entry = raw(0, &enc(&request(json!({ "Node": long }))));
        s.propose(entry).await?;
        assert!(s.reader().snapshot().node(&long).is_some());
        for verb in ["get", "delete"] {
            let ops = json!({"Ops": [{"Node": {"Verb": verb, "Node": {"Node": long}}}]});
            let answer: TxnResponse = de(&rpc(&addr(1), "Txn.Apply", &enc(&ops)).await?);
            assert_eq!(answer.errors, None, "{verb}");
        }
        assert!(s.reader().snapshot().node(&long).is_none());
        Ok(())
    });
}

// req: CAT-001, TXN-001, SNAP-001
#[test]
fn a_node_keeps_only_what_a_snapshot_has() {
    on_reference(async |s| {
        let set = |fields: &Value| {
            let mut node = json!({"Node": "n", "Address": "x"});
            node.as_object_mut()
                .unwrap()
                .extend(fields.as_object().unwrap().clone());
            enc(&json!({"Ops": [{"Node": {"Verb": "set", "Node": node}}]}))
        };
        let txn = async |fields: Value| -> Result<TxnResponse> {
            Ok(de(&rpc(&addr(1), "Txn.Apply", &set(&fields)).await?))
        };
        let reply = txn(json!({"Partition": "x".repeat(4097)})).await?;
        assert_eq!(reply.errors, None);
        let answer = reply.results.unwrap().pop().unwrap().node.unwrap();
        let stored = s.reader().snapshot().node("n").cloned().unwrap();
        for node in [&*answer, &stored] {
            // snapshot.md §6: a record of a node has no such key.
            assert_eq!(node.partition.len(), 0);
        }
        // No limit of their own is needed.
        for fields in [json!({"PeerName": "p"}), json!({"ID": "x".repeat(4097)})] {
            assert!(txn(fields).await?.errors.is_some());
        }
        Ok(())
    });
}

// req: CAT-001, TXN-001, ARC-6
#[test]
#[allow(clippy::too_many_lines, reason = "one case per field and limit")]
fn the_fields_of_a_node_are_limited() {
    on_reference(async |s| {
        // ruling: M5-Q72
        let pairs = |n: usize| -> Value {
            let pairs = (0..n).map(|i| (format!("k{i}"), json!("v")));
            Value::Object(pairs.collect())
        };
        let mut cases = vec![
            (
                "Address",
                json!("x".repeat(4096)),
                json!("x".repeat(4097)),
                "address of the node has 4097 bytes, at most 4096 are allowed",
            ),
            (
                "Locality",
                json!({"Region": "x".repeat(4096)}),
                json!({"Region": "x".repeat(4097)}),
                "region of the node has 4097 bytes, at most 4096 are allowed",
            ),
            (
                "Locality",
                json!({"Zone": "x".repeat(4096)}),
                json!({"Zone": "x".repeat(4097)}),
                "zone of the node has 4097 bytes, at most 4096 are allowed",
            ),
        ];
        for (field, text) in [
            (
                "Meta",
                [
                    "node has 65 pairs of metadata, at most 64 are allowed",
                    "node has a key of metadata of 129 bytes, at most 128 are allowed",
                    "node has a value of metadata of 513 bytes, at most 512 are allowed",
                ],
            ),
            (
                "TaggedAddresses",
                [
                    "node has 65 pairs of tagged addresses, at most 64 are allowed",
                    "node has a key of tagged addresses of 129 bytes, at most 128 are allowed",
                    "node has a value of tagged addresses of 513 bytes, at most 512 are allowed",
                ],
            ),
        ] {
            // Agents register keys that a service cannot have.
            let key = |n: usize| format!("consul-é/{}", "k".repeat(n - 10));
            cases.push((field, pairs(64), pairs(65), text[0]));
            cases.push((
                field,
                json!({key(128): "v"}),
                json!({key(129): "v"}),
                text[1],
            ));
            cases.push((
                field,
                json!({"k": "v".repeat(512)}),
                json!({"k": "v".repeat(513)}),
                text[2],
            ));
        }
        // Of tagged addresses all names count alike.
        let with = |own: usize, reserved: usize| {
            let mut all = pairs(own);
            let more = (0..reserved).map(|i| (format!("consul-{i}"), json!("")));
            all.as_object_mut().unwrap().extend(more);
            all
        };
        cases.push((
            "Meta",
            with(64, 16),
            with(64, 17),
            "node has 17 pairs of metadata with the prefix 'consul-', at most 16 are allowed",
        ));
        cases.push((
            "TaggedAddresses",
            with(60, 4),
            with(60, 5),
            "node has 65 pairs of tagged addresses, at most 64 are allowed",
        ));
        for (field, most, more, text) in cases {
            let both = |value: &Value| {
                let mut node = json!({"Node": "n", "Address": "x"});
                node[field] = value.clone();
                let txn = json!({"Ops": [{"Node": {"Verb": "set", "Node": node}}]});
                if let Some(meta) = node.as_object_mut().unwrap().remove("Meta") {
                    node["NodeMeta"] = meta;
                }
                (
                    enc(&serde_json::from_value::<RegisterRequest>(node).unwrap()),
                    enc(&txn),
                )
            };
            let text = format!("the {text}");
            let index = s.reader().snapshot().index();
            let (registration, txn) = both(&more);
            assert_eq!(refused(1, "Catalog.Register", &registration).await, text);
            let answer: TxnResponse = de(&rpc(&addr(1), "Txn.Apply", &txn).await?);
            assert_eq!(answer.errors.unwrap()[0].what, text);
            assert_eq!(s.reader().snapshot().index(), index);

            let (registration, txn) = both(&most);
            rpc(&addr(1), "Catalog.Register", &registration).await?;
            let answer: TxnResponse = de(&rpc(&addr(1), "Txn.Apply", &txn).await?);
            assert_eq!(answer.errors, None, "{text}");
        }
        // An agent with 64 pairs of its own (config.md §5.1).
        let mut meta = pairs(64);
        meta["consul-network-segment"] = json!("");
        meta["consul-version"] = json!("2.1.1");
        let agent = json!({"Node": "agent", "Address": "x", "NodeMeta": meta});
        let agent = enc(&serde_json::from_value::<RegisterRequest>(agent)?);
        rpc(&addr(1), "Catalog.Register", &agent).await?;
        let stored = s
            .reader()
            .snapshot()
            .node("agent")
            .unwrap()
            .meta
            .as_ref()
            .unwrap()
            .len();
        assert_eq!(stored, 66);
        // Only a transaction can name another datacenter.
        let far = json!({"Node": "n", "Datacenter": "x".repeat(4097)});
        let txn = enc(&json!({"Ops": [{"Node": {"Verb": "cas", "Node": far}}]}));
        let answer: TxnResponse = de(&rpc(&addr(1), "Txn.Apply", &txn).await?);
        let text = "the datacenter of the node has 4097 bytes, at most 4096 are allowed";
        assert_eq!(answer.errors.unwrap()[0].what, text);
        // The state takes what a snapshot or a log has, and the other verbs still reach it.
        let entry = json!({"Node": "old", "Address": "x", "NodeMeta": pairs(65)});
        let entry: RegisterRequest = serde_json::from_value(entry)?;
        s.propose(raw(0, &enc(&entry))).await?;
        for verb in ["get", "delete"] {
            let node = json!({"Node": "old", "Meta": pairs(65)});
            let ops = json!({"Ops": [{"Node": {"Verb": verb, "Node": node}}]});
            let answer: TxnResponse = de(&rpc(&addr(1), "Txn.Apply", &enc(&ops)).await?);
            assert_eq!(answer.errors, None, "{verb}");
        }
        assert!(s.reader().snapshot().node("old").is_none());
        Ok(())
    });
}
