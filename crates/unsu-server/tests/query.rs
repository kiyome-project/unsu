//! `PreparedQuery.*` over RPC (`rpc.md` §5.1, §9.4, §9.12, §9.17 s and u; `http-api.md` §3.1,
//! §3.4.2, §7.2, §7.7; rulings M4c-Q133 to Q136).
//!
//! The execute state, after the `query` scenario of `http-api.md` §7.2: nodes `ext-1`, `ext-2`
//! and `ext-3`, each with an instance `web` of service `web` and a passing check `k<n>` on it;
//! coordinates `ext-2` at 0, `ext-1` at 1 and `ext-3` at 10 on the first axis (§7.7).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only crate

mod support;

use std::collections::BTreeSet;
use std::time::Duration;

use kiyome_core::IdGen as _;
use kiyome_rpc::{CallError, EMPTY_MAP};
use kiyome_testkit::SeqIdGen;
use serde::de::DeserializeOwned;
use support::{Cluster, Opts, Result, addr, enc, heal, isolate, rpc, sim};
use tokio::time::Instant;
use unsu_state::{Table, TableIndexFor as _};
use unsu_structs::{
    CoordinateCoordinate, DCSpecificRequest, HealthCheck, IndexedPreparedQueries, NodeService,
    PreparedQuery, PreparedQueryExecuteRequest, PreparedQueryExecuteResponse,
    PreparedQueryExplainResponse, PreparedQueryRequest, PreparedQuerySpecificRequest,
    QueryDNSOptions, QuerySource, QueryTemplateOptions, RegisterRequest, ServiceQuery, Session,
    SessionRequest,
};

/// "At once", on a pool already used.
const AT_ONCE: Duration = Duration::from_millis(50);
/// `http-api.md` §7.2: the text of a lookup by something that is not an ID.
const NOT_AN_ID: &str = "failed prepared query lookup: index error: UUID must be 36 characters";
/// `http-api.md` §7.2, `rpc.md` §3.1.
const NOT_FOUND: &str = "Query not found";
/// `rpc.md` §9.4: a follower's prefix.
const FORWARDED: &str = "rpc error making call: ";

fn de<T: DeserializeOwned>(body: &[u8]) -> T {
    kiyome_codec::from_slice(body).unwrap()
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

/// The `Error` of a refused call on host `i`.
async fn refused(i: usize, method: &str, body: &[u8]) -> String {
    match rpc(&addr(i), method, body).await {
        Err(CallError::Remote(e)) => e,
        other => panic!("{method} on s{i}: {other:?}"),
    }
}

/// Starts host 1, waits for it to lead and opens the test pool.
async fn up(c: &Cluster) -> Result {
    c.started().await?;
    c.wait_leader(&[1]).await?;
    rpc(&addr(1), "Status.Leader", &EMPTY_MAP).await?;
    Ok(())
}

/// A static query `name` for `service`.
fn query(name: &str, service: &str) -> PreparedQuery {
    PreparedQuery {
        name: name.into(),
        service: ServiceQuery {
            service: service.into(),
            ..ServiceQuery::default()
        },
        ..PreparedQuery::default()
    }
}

fn apply_body(op: &str, q: PreparedQuery) -> Vec<u8> {
    enc(&PreparedQueryRequest {
        op: op.into(),
        query: Some(Box::new(q)),
        ..PreparedQueryRequest::default()
    })
}

/// `PreparedQuery.Apply` on host `i`: its reply.
async fn apply(i: usize, op: &str, q: PreparedQuery) -> String {
    de(&rpc(&addr(i), "PreparedQuery.Apply", &apply_body(op, q))
        .await
        .unwrap())
}

fn get_body(id: &str) -> Vec<u8> {
    enc(&PreparedQuerySpecificRequest {
        query_id: id.into(),
        ..PreparedQuerySpecificRequest::default()
    })
}

fn list_body(min: u64, wait: Duration, filter: &str) -> Vec<u8> {
    enc(&DCSpecificRequest {
        min_query_index: min,
        max_query_time: i64::try_from(wait.as_nanos()).unwrap(),
        filter: filter.into(),
        ..DCSpecificRequest::default()
    })
}

/// `PreparedQuery.List` on host 1: the queries and the index.
async fn list(filter: &str) -> (Option<Vec<PreparedQuery>>, u64) {
    let reply = rpc(
        &addr(1),
        "PreparedQuery.List",
        &list_body(0, Duration::ZERO, filter),
    )
    .await
    .unwrap();
    let r: IndexedPreparedQueries = de(&reply);
    (r.queries, r.index)
}

fn exec_req(name: &str) -> PreparedQueryExecuteRequest {
    PreparedQueryExecuteRequest {
        query_id_or_name: name.into(),
        ..PreparedQueryExecuteRequest::default()
    }
}

/// `PreparedQuery.Execute` of `r` on host `i`.
async fn execute(i: usize, r: &PreparedQueryExecuteRequest) -> PreparedQueryExecuteResponse {
    de(&rpc(&addr(i), "PreparedQuery.Execute", &enc(r))
        .await
        .unwrap())
}

/// The node names of an execute reply, in its order.
fn order(r: &PreparedQueryExecuteResponse) -> Vec<String> {
    let nodes = r.nodes.iter().flatten();
    nodes
        .map(|n| n.node.as_ref().unwrap().node.clone())
        .collect()
}

/// The node names of an execute of `q`, in name order.
async fn kept(q: PreparedQuery) -> Vec<String> {
    let name = q.name.clone();
    apply(1, "create", q).await;
    let mut names = order(&execute(1, &exec_req(&name)).await);
    names.sort();
    names
}

fn check(node: &str, id: &str, status: &str) -> HealthCheck {
    HealthCheck {
        node: node.into(),
        check_id: id.into(),
        name: id.into(),
        service_id: "web".into(),
        status: status.into(),
        ..HealthCheck::default()
    }
}

/// `ext-<n>` with node meta `meta`, its `web` instance with `tags` and service meta
/// `service_meta`, and the passing check `k<n>`.
fn ext(n: u8, meta: &[(&str, &str)], tags: &[&str], service_meta: &[(&str, &str)]) -> Vec<u8> {
    let pairs = |m: &[(&str, &str)]| {
        (!m.is_empty()).then(|| {
            m.iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect()
        })
    };
    let node = format!("ext-{n}");
    enc(&RegisterRequest {
        address: format!("192.0.2.5{n}"),
        node_meta: pairs(meta),
        service: Some(Box::new(NodeService {
            id: "web".into(),
            service: "web".into(),
            tags: Some(strings(tags)),
            meta: pairs(service_meta),
            port: 80,
            ..NodeService::default()
        })),
        checks: Some(vec![check(&node, &format!("k{n}"), "passing")]),
        node,
        ..RegisterRequest::default()
    })
}

/// Registers the three nodes on host `i` and their coordinates (`http-api.md` §7.7).
async fn execute_state(c: &Cluster, i: usize) -> Result {
    for r in [
        ext(1, &[("rack", "r1"), ("zone", "z1")], &["a"], &[("v", "1")]),
        ext(2, &[("rack", "r1")], &["a", "b"], &[("v", "2"), ("x", "y")]),
        ext(3, &[("rack", "r2")], &["c"], &[("v", "2")]),
    ] {
        assert_eq!(rpc(&addr(i), "Catalog.Register", &r).await?, EMPTY_MAP);
    }
    let coords = [("ext-1", 1.0), ("ext-2", 0.0), ("ext-3", 10.0)].map(|(node, x)| {
        let mut vec = vec![0.0; 8];
        vec[0] = x;
        let coord = CoordinateCoordinate {
            vec: Some(vec),
            error: 1.5,
            height: 0.0001,
            ..CoordinateCoordinate::default()
        };
        (node, coord)
    });
    // A plain `Server` runs no batch loop: the batch entry itself (server.md §8.1).
    c.propose(&[i], support::coordinate_batch(&coords)).await?;
    Ok(())
}

// req: PQ-001, ARC-7, WIRE-004
#[test]
fn session_and_query_ids_are_assigned_before_propose() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        c.propose(&[1], support::register("n1")).await?;
        // R6, ruling M4c-Q66, Q133: both IDs come from `env.ids()`, SeqIdGen on each host.
        let expected = SeqIdGen::default();
        let s = enc(&SessionRequest {
            op: "create".into(),
            session: Session {
                node: "n1".into(),
                ..Session::default()
            },
            ..SessionRequest::default()
        });
        let session: String = de(&rpc(&addr(1), "Session.Apply", &s).await?);
        assert_eq!(session, expected.generate().to_string());
        let id = apply(
            1,
            "create",
            PreparedQuery {
                session,
                ..query("", "web")
            },
        )
        .await;
        assert_eq!(id, expected.generate().to_string());
        let reply = rpc(&addr(1), "PreparedQuery.Get", &get_body(&id)).await?;
        let queries = de::<IndexedPreparedQueries>(&reply).queries.unwrap();
        assert_eq!(queries.len(), 1);
        assert_eq!(
            (queries[0].id.as_str(), queries[0].service.service.as_str()),
            (id.as_str(), "web")
        );
        Ok(())
    });
    sim.run().unwrap();
}

// req: PQ-001, WIRE-004
#[test]
fn an_id_in_a_create_is_refused() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let log = last_log(&c, 1);
        // http-api.md §9.14; ruling: M5-Q54.
        let given = PreparedQuery {
            id: "6f2a9c1e-0000-4000-8000-000000000001".into(),
            ..query("a", "web")
        };
        let body = apply_body("create", given);
        assert_eq!(
            refused(1, "PreparedQuery.Apply", &body).await,
            "ID must be empty when creating a new prepared query"
        );
        assert_eq!((list("").await, last_log(&c, 1)), ((None, 1), log));
        Ok(())
    });
    sim.run().unwrap();
}

// req: PQ-001, WIRE-004
#[test]
fn a_dns_ttl_is_a_duration_of_zero_or_more() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let with_ttl = |id: &str, ttl: &str| {
            let mut query = PreparedQuery {
                id: id.into(),
                ..query("a", "web")
            };
            query.dns.ttl = ttl.into();
            query
        };
        let id = apply(1, "create", with_ttl("", "0s")).await;
        let log = last_log(&c, 1);
        // http-api.md §9.14.
        for (ttl, text) in [
            (
                "abc",
                r#"Invalid prepared query: Bad DNS TTL 'abc': time: invalid duration "abc""#,
            ),
            (
                "-1s",
                "Invalid prepared query: DNS TTL '-1000000000', must be >=0",
            ),
        ] {
            for (op, id) in [("create", ""), ("update", &*id)] {
                let body = apply_body(op, with_ttl(id, ttl));
                assert_eq!(refused(1, "PreparedQuery.Apply", &body).await, text, "{op}");
            }
        }
        assert_eq!(last_log(&c, 1), log);
        // A delete looks at the ID alone.
        apply(1, "delete", with_ttl(&id, "abc")).await;
        assert_eq!(list("").await.0, None);
        Ok(())
    });
    sim.run().unwrap();
}

// req: PQ-001, WIRE-004
#[test]
fn prepared_query_crud_follows_section_5_1() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        let table = || {
            let s = c.server(1).unwrap().reader().snapshot();
            s.table_index_for(&[Table::PreparedQueries])
        };
        // http-api.md §7.2: nil when empty, index 1 on a fresh store.
        assert_eq!(list("").await, (None, 1));
        // rpc.md §5.1: `create` answers the ID, `update` and `delete` "".
        let id = apply(1, "create", query("a", "web")).await;
        assert_eq!(id.len(), 36);
        let (queries, index) = list("").await;
        assert_eq!(index, table());
        assert_eq!(queries.unwrap()[0].name, "a");
        let reply = rpc(&addr(1), "PreparedQuery.Get", &get_body(&id)).await?;
        let got: IndexedPreparedQueries = de(&reply);
        assert_eq!(got.index, table());
        assert_eq!(got.queries.unwrap()[0].id, id);

        // http-api.md §3.4.2 run W: a `List` blocked on the index wakes on an update.
        let before = table();
        let blocked = tokio::spawn(async move {
            let start = Instant::now();
            let b = list_body(before, Duration::from_secs(6), "");
            let reply = rpc(&addr(1), "PreparedQuery.List", &b).await.unwrap();
            (de::<IndexedPreparedQueries>(&reply), start.elapsed())
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let updated = PreparedQuery {
            id: id.clone(),
            ..query("b", "web")
        };
        assert_eq!(apply(1, "update", updated).await, "");
        let (woke, took) = blocked.await?;
        assert!(woke.index > before, "{} -> {}", before, woke.index);
        assert!(took <= Duration::from_millis(1200), "{took:?}");
        assert_eq!(woke.queries.unwrap()[0].name, "b");

        let gone = PreparedQuery {
            id: id.clone(),
            ..PreparedQuery::default()
        };
        assert_eq!(apply(1, "delete", gone).await, "");
        assert_eq!(list("").await, (None, table()));
        Ok(())
    });
    sim.run().unwrap();
}

// req: PQ-001, WIRE-004
#[test]
fn get_refusals_follow_section_3_1() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
        let unknown = "4f6d2b1a-0000-4000-8000-00000000abcd";
        // rpc.md §9.4, http-api.md §7.2: bare on the leader, one prefix through a follower.
        for (id, text) in [("q1", NOT_AN_ID), (unknown, NOT_FOUND)] {
            assert_eq!(
                refused(leader, "PreparedQuery.Get", &get_body(id)).await,
                text
            );
            assert_eq!(
                refused(follower, "PreparedQuery.Get", &get_body(id)).await,
                format!("{FORWARDED}{text}")
            );
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: PQ-001, CAT-003, WIRE-004
#[test]
#[allow(clippy::too_many_lines, reason = "one block per rule of the reply")]
fn execute_follows_http_api_7_2() {
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        execute_state(&c, 1).await?;
        let all = strings(&["ext-1", "ext-2", "ext-3"]);

        // http-api.md §7.2 filtering: every tag, `!` absent; every meta pair.
        let with = |name: &str, f: fn(&mut ServiceQuery)| {
            let mut q = query(name, "web");
            f(&mut q.service);
            q
        };
        let tags = with("tags", |s| s.tags = Some(strings(&["a", "!b"])));
        assert_eq!(kept(tags).await, ["ext-1"]);
        let meta = with("nm", |s| {
            s.node_meta = Some([("rack".into(), "r1".into()), ("zone".into(), "z1".into())].into());
        });
        assert_eq!(kept(meta).await, ["ext-1"]);
        let meta = with("nm1", |s| {
            s.node_meta = Some([("rack".into(), "r1".into())].into());
        });
        assert_eq!(kept(meta).await, ["ext-1", "ext-2"]);
        let meta = with("sm", |s| {
            s.service_meta = Some([("v".into(), "2".into())].into());
        });
        assert_eq!(kept(meta).await, ["ext-2", "ext-3"]);
        let meta = with("sm2", |s| {
            s.service_meta = Some([("v".into(), "2".into()), ("x".into(), "y".into())].into());
        });
        assert_eq!(kept(meta).await, ["ext-2"]);

        // http-api.md §7.2, §7.7: the order from `?near` (`Source.Node`) or `Service.Near`.
        let near = strings(&["ext-3", "ext-1", "ext-2"]);
        let plain = apply(1, "create", query("plain", "web")).await;
        let mut r = exec_req("plain");
        r.source = QuerySource {
            node: "ext-3".into(),
            ..QuerySource::default()
        };
        assert_eq!(order(&execute(1, &r).await), near);
        apply(1, "create", with("near", |s| s.near = "ext-3".into())).await;
        let mut r = exec_req("near");
        assert_eq!(order(&execute(1, &r).await), near);
        // ruling: M4c-Q128: `_agent` is the request's `Agent.Node`.
        apply(1, "create", with("agent", |s| s.near = "_agent".into())).await;
        let mut a = exec_req("agent");
        a.agent.node = "ext-2".into();
        assert_eq!(order(&execute(1, &a).await), ["ext-2", "ext-1", "ext-3"]);
        // `?limit` cuts after sorting.
        r.limit = 2;
        assert_eq!(order(&execute(1, &r).await), ["ext-3", "ext-1"]);
        // rpc.md §9.17 u: without a source, shuffled.
        let mut seen = BTreeSet::new();
        for _ in 0..20 {
            let got = order(&execute(1, &exec_req(&plain)).await);
            let mut sorted = got.clone();
            sorted.sort();
            assert_eq!(sorted, all);
            seen.insert(got);
        }
        assert!(seen.len() >= 2, "{seen:?}");

        // ruling: M4c-Q136: the reply's other fields; a template's expanded `Service`.
        let tpl = PreparedQuery {
            dns: QueryDNSOptions { ttl: "10s".into() },
            template: QueryTemplateOptions {
                r#type: "name_prefix_match".into(),
                ..QueryTemplateOptions::default()
            },
            ..query("tpl-", "${name.suffix}")
        };
        apply(1, "create", tpl).await;
        let reply = execute(1, &exec_req("tpl-web")).await;
        assert_eq!(
            (
                reply.index,
                reply.failovers,
                reply.datacenter.as_str(),
                reply.dns.ttl.as_str(),
                reply.service.as_str(),
                reply.peer_name.as_str(),
            ),
            (1, 0, "dc1", "10s", "web", "")
        );
        assert_eq!(reply.nodes.as_ref().unwrap().len(), 3);
        let ext1 = reply
            .nodes
            .unwrap()
            .into_iter()
            .find(|n| n.node.as_ref().unwrap().node == "ext-1")
            .unwrap();
        assert_eq!(ext1.service.unwrap().id, "web");
        assert_eq!(ext1.checks.unwrap()[0].check_id, "k1");
        // http-api.md §7.2: a missing failover datacenter is skipped.
        let failover = with("failover", |s| {
            s.failover.datacenters = Some(strings(&["dc9"]));
        });
        assert_eq!(kept(failover).await, all);
        // ruling: M4c-Q128: `_ip` sorts nothing without an address, and refuses nothing.
        assert_eq!(kept(with("ip", |s| s.near = "_ip".into())).await, all);
        // ruling: M4c-Q136: no instance until the mesh and peering phases.
        let mut r = exec_req("plain");
        r.connect = true;
        assert_eq!(execute(1, &r).await.nodes, None);
        let peer = with("peer", |s| s.peer = "p".into());
        assert_eq!(kept(peer).await, Vec::<String>::new());

        // http-api.md §7.2: a critical check removes an instance, `OnlyPassing` a warning one
        // too; `IgnoreCheckIDs` leaves the named check out of that, not out of `Checks`.
        let failing = |n: u8, id: &str, status: &str| {
            let node = format!("ext-{n}");
            enc(&RegisterRequest {
                node: node.clone(),
                skip_node_update: true,
                check: Some(Box::new(check(&node, id, status))),
                ..RegisterRequest::default()
            })
        };
        for r in [
            failing(1, "warn", "warning"),
            failing(2, "crit", "critical"),
        ] {
            assert_eq!(rpc(&addr(1), "Catalog.Register", &r).await?, EMPTY_MAP);
        }
        assert_eq!(kept(query("health", "web")).await, ["ext-1", "ext-3"]);
        assert_eq!(
            kept(with("passing", |s| s.only_passing = true)).await,
            ["ext-3"]
        );
        let ignore = with("ignore", |s| s.ignore_check_i_ds = Some(strings(&["crit"])));
        assert_eq!(kept(ignore).await, all);
        let reply = execute(1, &exec_req("ignore")).await;
        let ext2 = reply
            .nodes
            .unwrap()
            .into_iter()
            .find(|n| n.node.as_ref().unwrap().node == "ext-2")
            .unwrap();
        let ids: Vec<String> = ext2
            .checks
            .unwrap()
            .into_iter()
            .map(|c| c.check_id)
            .collect();
        assert_eq!(ids, ["crit", "k2"]);

        // http-api.md §7.2: an unknown name.
        let b = enc(&exec_req("nope"));
        assert_eq!(refused(1, "PreparedQuery.Execute", &b).await, NOT_FOUND);
        Ok(())
    });
    sim.run().unwrap();
}

// req: PQ-001, WIRE-004
#[test]
fn stale_execute_answers_from_the_followers_state() {
    // rpc.md §9.4: a stale read is the follower's own; part of `execute_follows_http_api_7_2`
    // in the plan, here because the test pool keeps one simulation's sessions.
    let mut sim = sim(120);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let others: Vec<usize> = c.all().into_iter().filter(|i| *i != leader).collect();
        let (cut, peer) = (others[0], others[1]);
        execute_state(&c, leader).await?;
        c.converged(&c.all()).await?;
        isolate(cut, &[leader, peer]);
        apply(leader, "create", query("late", "web")).await;
        let mut r = exec_req("late");
        r.allow_stale = true;
        let b = enc(&r);
        support::wait_until("the query on the connected follower", || {
            c.data(peer)
                .is_some_and(|d| d.resolve_query("late").is_ok_and(|q| q.is_some()))
        })
        .await?;
        assert_eq!(refused(cut, "PreparedQuery.Execute", &b).await, NOT_FOUND);
        assert_eq!(execute(peer, &r).await.nodes.unwrap().len(), 3);
        heal(cut, &[leader, peer]);
        c.converged(&c.all()).await?;
        assert_eq!(execute(cut, &r).await.nodes.unwrap().len(), 3);
        Ok(())
    });
    sim.run().unwrap();
}

// req: PQ-001, WIRE-004
#[test]
fn explain_expands_templates() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        // http-api.md §7.2 `create-template-vars`, `explain-template-vars`.
        let vars = PreparedQuery {
            template: QueryTemplateOptions {
                r#type: "name_prefix_match".into(),
                regexp: "^var-(.*)$".into(),
                remove_empty_tags: true,
            },
            service: ServiceQuery {
                service: "web".into(),
                tags: Some(recorded_template_tags()),
                ..ServiceQuery::default()
            },
            ..query("var-", "")
        };
        let template = apply(1, "create", vars).await;
        let explain = |name: &str| {
            let b = enc(&exec_req(name));
            async move {
                de::<PreparedQueryExplainResponse>(
                    &rpc(&addr(1), "PreparedQuery.Explain", &b).await.unwrap(),
                )
            }
        };
        let got = explain("var-abc").await;
        assert_eq!(got.index, 1);
        let q = got.query;
        assert_eq!(
            (q.id.as_str(), q.name.as_str()),
            (template.as_str(), "var-")
        );
        assert_eq!(q.service.service, "web");
        assert_eq!(
            q.service.tags.unwrap(),
            ["abc", "var-abc", "var-", "abc", "var-abc"]
        );
        // ruling: M8-Q29: a template goes by its name only.
        let b = enc(&exec_req(&template));
        assert_eq!(
            refused(1, "PreparedQuery.Execute", &b).await,
            "prepared query templates can only be resolved up by name, not by ID"
        );
        // A static query explains to itself, by name and by ID.
        let id = apply(1, "create", query("static", "api")).await;
        for name in ["static", id.as_str()] {
            let got = explain(name).await;
            assert_eq!(got.index, 1);
            assert_eq!(
                (got.query.id.as_str(), got.query.service.service.as_str()),
                (id.as_str(), "api")
            );
        }
        let b = enc(&exec_req("nope"));
        assert_eq!(refused(1, "PreparedQuery.Explain", &b).await, NOT_FOUND);
        Ok(())
    });
    sim.run().unwrap();
}

// req: PQ-001, ARC-6, FSM-2
#[test]
fn a_restored_template_beyond_the_limits_matches_nothing() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        // ruling: M5-Q69: it held a thread for 5.6 s once it matched.
        let bad = PreparedQuery {
            template: QueryTemplateOptions {
                r#type: "name_prefix_match".into(),
                regexp: format!("^(?:{}){{4}}$", "(a*)".repeat(1000)),
                ..QueryTemplateOptions::default()
            },
            ..query("a", "web${match(0)}")
        };
        let body = apply_body("create", bad.clone());
        assert_eq!(
            refused(1, "PreparedQuery.Apply", &body).await,
            "raft apply failed: failed compiling template: Bad Regexp: pattern compiles to more \
             than 69632 bytes"
        );
        let good = kiyome_snapshot::read_archive(&support::archive_with(5, &[])[..])?;
        let mut bin = good.state_bin.clone();
        let bad = PreparedQuery {
            id: "6f2a9c1e-0000-4000-8000-000000000001".into(),
            ..bad
        };
        kiyome_snapshot::StateBin::write_record(&mut bin, 7, &enc(&bad));
        let archive = kiyome_snapshot::write_archive(Vec::new(), &good.meta, &bin, 0)?;
        let server = c.server(1).unwrap();
        server.restore(archive).await?;
        let body = enc(&exec_req(&"a".repeat(200)));
        let explained = rpc(&addr(1), "PreparedQuery.Explain", &body).await?;
        let explained: PreparedQueryExplainResponse = de(&explained);
        assert_eq!(explained.query.id, bad.id);
        assert_eq!(explained.query.service.service, "web");
        let executed = rpc(&addr(1), "PreparedQuery.Execute", &body).await?;
        let executed: PreparedQueryExecuteResponse = de(&executed);
        assert_eq!(executed.service, "web");
        assert_eq!(server.halted(), None);
        Ok(())
    });
    sim.run().unwrap();
}

// req: PQ-001, WIRE-004
#[test]
fn execute_and_explain_do_not_block() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        up(&c).await?;
        apply(1, "create", query("q", "web")).await;
        // ruling: M4c-Q134: `Index` 1, so `MinQueryIndex` 5 would block a read for its wait.
        let r = PreparedQueryExecuteRequest {
            min_query_index: 5,
            max_query_time: 3_000_000_000,
            ..exec_req("q")
        };
        for method in ["PreparedQuery.Execute", "PreparedQuery.Explain"] {
            let start = Instant::now();
            let reply = rpc(&addr(1), method, &enc(&r)).await?;
            assert!(
                start.elapsed() <= AT_ONCE,
                "{method}: {:?}",
                start.elapsed()
            );
            assert_eq!(de::<unsu_structs::QueryMeta>(&reply).index, 1, "{method}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// openraft's last log index on host `i`.
fn last_log(c: &Cluster, i: usize) -> Option<u64> {
    c.server(i).unwrap().metrics().borrow().last_log_index
}

/// `name` padded with `x` to `len` bytes.
fn padded(name: &str, len: usize) -> String {
    format!("{name}{}", "x".repeat(len - name.len()))
}

// req: PQ-001, ARC-6, WIRE-004
#[test]
fn expansion_and_name_limits_follow_m4c_q144() {
    let mut sim = sim(60);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
        // ruling: M4c-Q144: 10 000 `${name.full}` of a 1 KiB name would add about 10 MiB.
        let boom = PreparedQuery {
            template: QueryTemplateOptions {
                r#type: "name_prefix_match".into(),
                ..QueryTemplateOptions::default()
            },
            service: ServiceQuery {
                service: "web".into(),
                tags: Some(vec!["${name.full}".repeat(10_000)]),
                ..ServiceQuery::default()
            },
            ..query("boom-", "")
        };
        apply(leader, "create", boom).await;
        let exact = padded("q", 1024);
        let id = apply(leader, "create", query(&exact, "api")).await;
        c.converged(&c.all()).await?;
        let growth = "prepared query template expansion would add more than 65536 bytes";
        let too_long = "a prepared query ID or name is limited to 1024 bytes";
        let cases = [
            (padded("boom-", 1024), growth),
            (padded("boom-", 1025), too_long),
            (padded("q", 1025), too_long),
        ];
        let mut raw = support::Raw::open(&addr(leader)).await?;
        let before = last_log(&c, leader);
        for method in ["PreparedQuery.Execute", "PreparedQuery.Explain"] {
            for (name, text) in &cases {
                let b = enc(&exec_req(name));
                // Refused at once, the stream still usable (rpc.md §3.1).
                let (error, reply) = raw.call(method, &b).await?;
                assert_eq!(
                    (error.as_str(), reply.as_slice()),
                    (*text, &EMPTY_MAP[..]),
                    "{method}"
                );
                let (error, reply) = raw.call("Status.Leader", &EMPTY_MAP).await?;
                assert_eq!((error.as_str(), de::<String>(&reply)), ("", addr(leader)));
                // rpc.md §9.4: one prefix through a follower.
                let e = refused(follower, method, &b).await;
                assert_eq!(e, format!("{FORWARDED}{text}"), "{method}");
            }
        }
        // 1 KiB exactly is resolved.
        let b = enc(&exec_req(&exact));
        let reply = rpc(&addr(leader), "PreparedQuery.Explain", &b).await?;
        assert_eq!(de::<PreparedQueryExplainResponse>(&reply).query.id, id);
        // Reads: no Raft entry.
        assert_eq!(last_log(&c, leader), before);
        raw.driver.abort();
        Ok(())
    });
    sim.run().unwrap();
}

/// Answers the same ID on every draw.
#[derive(Debug, Default)]
struct SameId;

impl kiyome_core::IdGen for SameId {
    fn generate(&self) -> uuid::Uuid {
        uuid::Uuid::from_u128(7)
    }
}

// req: PQ-001, ARC-7
#[test]
fn exhausted_query_id_draws_are_refused() {
    let mut sim = sim(60);
    let opts = Opts {
        ids: Some(|| std::sync::Arc::new(SameId)),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 1, &opts);
    sim.client("test", async move {
        up(&c).await?;
        let first = apply(1, "create", query("a", "web")).await;
        assert_eq!(first, uuid::Uuid::from_u128(7).to_string());
        // ruling: M4c-Q78, Q133: 16 draws, all taken, so the check refuses the empty ID bare,
        // before the proposal.
        let log = last_log(&c, 1);
        let e = refused(
            1,
            "PreparedQuery.Apply",
            &apply_body("create", query("b", "web")),
        )
        .await;
        assert_eq!(e, "invalid prepared query ID ''");
        assert_eq!(last_log(&c, 1), log);
        Ok(())
    });
    sim.run().unwrap();
}

/// The five template tags of the recorded `create-template-vars` step (`http-api.md` §7.2),
/// read from the recording itself.
fn recorded_template_tags() -> Vec<String> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/api/recorded/query.json");
    let rec: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let step = rec["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "create-template-vars")
        .unwrap();
    step["request"]["body"]["Service"]["Tags"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t.as_str().unwrap().to_owned())
        .collect()
}
