//! What answers take that repeat a node's data for each of its instances, and what reads take that
//! wait for a permit or for a change (rulings M5-Q40, M5-Q43, M5-Q73). Its own test binary, so `dhat` can be the global allocator.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test-only crate

mod support;

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use support::{Cluster, Opts, Result, enc, raw, sim};
use tokio::sync::Semaphore;
use unsu_fsm::{Applied, Fsm};
use unsu_rpc::Request;
use unsu_server::{Permit, Server, with_places};
use unsu_structs::{
    ChecksInStateRequest, DCSpecificRequest, DirEntry, HealthCheck, IndexedCheckServiceNodes,
    IndexedHealthChecks, IndexedNodeServiceList, IndexedNodeServices, IndexedServiceNodes,
    KVSRequest, KeyListRequest, Node, NodeService, NodeSpecificRequest, PreparedQuery,
    PreparedQueryExecuteRequest, PreparedQueryExecuteResponse, PreparedQueryRequest, QueryMeta,
    RegisterRequest, ServiceQuery, ServiceSpecificRequest, TxnNodeOp, TxnOp, TxnRequest,
};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const TOO_LARGE: &str = "the answer is larger than 64 MiB; a filter makes it smaller, and so \
                         does the limit of a prepared query";

/// Registers `node` with `meta` bytes of metadata, `checks` node checks with `status` and
/// `instances` of `service`, past the checks of an endpoint.
async fn node(
    s: &Server,
    node: &str,
    meta: usize,
    (checks, status): (usize, &str),
    (instances, service): (usize, &str),
) -> Result {
    let checks = (0..checks).map(|i| HealthCheck {
        node: node.into(),
        check_id: format!("c{i:04}"),
        status: status.into(),
        ..HealthCheck::default()
    });
    let register = |r: RegisterRequest| s.propose(raw(0, &enc(&r)));
    let first = RegisterRequest {
        node: node.into(),
        address: "192.0.2.1".into(),
        node_meta: Some([("m".to_owned(), "v".repeat(meta))].into_iter().collect()),
        checks: Some(checks.collect()),
        ..RegisterRequest::default()
    };
    register(first).await?;
    for i in 0..instances {
        let one = RegisterRequest {
            node: node.into(),
            skip_node_update: true,
            service: Some(Box::new(NodeService {
                id: format!("{service}{i:04}"),
                service: service.into(),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        };
        register(one).await?;
    }
    let query = PreparedQueryRequest {
        op: "create".into(),
        query: Some(Box::new(PreparedQuery {
            name: format!("q-{service}"),
            service: ServiceQuery {
                service: service.into(),
                ..ServiceQuery::default()
            },
            ..PreparedQuery::default()
        })),
        ..PreparedQueryRequest::default()
    };
    called(s, Request::PreparedQueryApply(Box::new(query)))
        .await?
        .decode::<String>(&Permit::default())?;
    Ok(())
}

async fn called(
    s: &Server,
    request: Request,
) -> std::result::Result<unsu_server::RawReply, String> {
    s.call(request, "192.0.2.9:40000".parse().unwrap()).await
}

fn of_service(service: &str, health_filter_type: i64) -> Box<ServiceSpecificRequest> {
    Box::new(ServiceSpecificRequest {
        service_name: service.into(),
        health_filter_type,
        ..ServiceSpecificRequest::default()
    })
}

fn execute(service: &str, limit: i64) -> Request {
    Request::PreparedQueryExecute(Box::new(PreparedQueryExecuteRequest {
        query_id_or_name: format!("q-{service}"),
        limit,
        ..PreparedQueryExecuteRequest::default()
    }))
}

fn on_leader<T: Future<Output = Result> + 'static>(test: impl FnOnce(Server) -> T + 'static) {
    let mut sim = sim(600);
    let c = Cluster::start(&mut sim, 1, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        test(c.server(1).unwrap()).await
    });
    sim.run().unwrap();
}

// req: CAT-003, PQ-001, ARC-6
#[test]
fn an_answer_that_repeats_a_node_is_limited() {
    on_leader(async |s| {
        // 40 MiB and 80 MiB of metadata in the answer.
        node(&s, "a", 1 << 20, (1, "passing"), (40, "small")).await?;
        node(&s, "b", 1 << 20, (1, "passing"), (80, "large")).await?;
        let requests = |service: &str| {
            [
                Request::CatalogServiceNodes(of_service(service, 0)),
                Request::HealthServiceNodes(of_service(service, 0)),
                execute(service, 0),
            ]
        };
        for request in requests("small") {
            let reply = called(&s, request).await?;
            assert!(reply.len() > 40 << 20, "{}", reply.len());
        }
        for request in requests("large") {
            let method = request.method();
            // Counted from here, so the state does not count.
            let _profiler = dhat::Profiler::builder().testing().build();
            let refused = called(&s, request).await.err();
            let peak = dhat::HeapStats::get().max_bytes;
            assert_eq!(refused.as_deref(), Some(TOO_LARGE), "{method:?}");
            assert!(peak < 8 << 20, "{method:?}: {peak} bytes");
        }
        // The way out.
        let one = called(&s, execute("large", 1)).await?;
        let one: PreparedQueryExecuteResponse = one.decode(&Permit::default())?;
        assert_eq!(one.nodes.map(|n| n.len()), Some(1));
        let filtered = ServiceSpecificRequest {
            filter: "ServiceID == large0007".into(),
            ..*of_service("large", 0)
        };
        let one = called(&s, Request::CatalogServiceNodes(Box::new(filtered))).await?;
        let one: IndexedServiceNodes = one.decode(&Permit::default())?;
        assert_eq!(one.service_nodes.map(|n| n.len()), Some(1));
        Ok(())
    });
}

// req: CAT-003, WIRE-004, ARC-6
#[test]
fn leader_and_follower_limit_the_same_answer() {
    let mut sim = sim(600);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let leader = c.server(l).unwrap();
        let follower = c.server(if l == 1 { 2 } else { 1 }).unwrap();
        // A check has twice the bytes between servers that it has as JSON.
        node(&leader, "a", 0, (1000, "passing"), (120, "fits")).await?;
        node(&leader, "b", 0, (1000, "passing"), (145, "more")).await?;
        let there = called(&leader, Request::HealthServiceNodes(of_service("fits", 0))).await?;
        let here = called(
            &follower,
            Request::HealthServiceNodes(of_service("fits", 0)),
        )
        .await?;
        assert_eq!(there.len(), here.len());
        assert!((50 << 20..64 << 20).contains(&here.len()), "{}", here.len());
        for request in [
            Request::HealthServiceNodes(of_service("more", 0)),
            execute("more", 0),
        ] {
            let method = request.method();
            let there = called(&leader, request.clone()).await.err();
            assert_eq!(there.as_deref(), Some(TOO_LARGE), "{method:?}");
            // rpc.md §9.4: the prefix of a forwarded call.
            let text = format!("rpc error making call: {TOO_LARGE}");
            let here = called(&follower, request).await.err();
            assert_eq!(here, Some(text), "{method:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: CAT-003, PQ-001, DNS-001, ARC-6
#[test]
fn a_service_with_large_tags_is_refused_without_a_copy() {
    // ruling: M8-Q21
    on_leader(async |s| {
        let requests = |service: &str| {
            [
                Request::CatalogServiceNodes(of_service(service, 0)),
                Request::HealthServiceNodes(of_service(service, 0)),
                execute(service, 0),
            ]
        };
        // One instance too large alone; no write is as long. The other comes in the 12 MB that it has
        // between servers, and has 72 MB as JSON.
        let long = NodeService {
            id: "t".into(),
            service: "t".into(),
            tags: Some(vec!["t".repeat(100); 700_000]),
            ..NodeService::default()
        };
        let escaped = |i| NodeService {
            id: format!("j{i}"),
            service: "j".into(),
            tags: Some(vec!["\u{1}".repeat(3_000_000)]),
            ..NodeService::default()
        };
        let mut fsm = Fsm::new();
        fsm.apply(1, 0, &with_service("tags", long)).unwrap();
        s.restore(support::archive_of(1, &fsm)).await?;
        drop(fsm);
        for i in 0..4 {
            s.propose(with_service("json", escaped(i))).await?;
        }
        // The queries.
        node(&s, "more", 0, (0, ""), (0, "t")).await?;
        node(&s, "more", 0, (0, ""), (0, "j")).await?;
        let filtered = || ServiceSpecificRequest {
            filter: "Node.Node == none".into(),
            ..*of_service("t", 0)
        };
        let named = ServiceSpecificRequest {
            filter: "Node == none".into(),
            ..filtered()
        };
        let all = DCSpecificRequest {
            filter: "ServiceID == none".into(),
            ..DCSpecificRequest::default()
        };
        let with_filter = [
            Request::CatalogServiceNodes(Box::new(named)),
            Request::HealthServiceNodes(Box::new(filtered())),
            Request::CatalogListServices(Box::new(all)),
        ];
        let alone = requests("t").into_iter().chain(with_filter);
        let alone = alone.map(|r| (r, ONE_TOO_LARGE));
        for (request, text) in alone.chain(requests("j").map(|r| (r, TOO_LARGE))) {
            let method = request.method();
            let _profiler = dhat::Profiler::builder().testing().build();
            let refused = called(&s, request).await.err();
            let peak = dhat::HeapStats::get().max_bytes;
            assert_eq!(refused.as_deref(), Some(text), "{method:?}");
            assert!(peak < 16 << 20, "{method:?}: {peak} bytes");
        }
        // As DNS asks (ruling M8-Q24).
        for request in &requests("j")[1..] {
            let places = Arc::new(Semaphore::new(1));
            let _profiler = dhat::Profiler::builder().testing().build();
            let call = Box::pin(called(&s, request.clone()));
            let refused = with_places(places, call).await.unwrap().err();
            let peak = dhat::HeapStats::get().max_bytes;
            assert_eq!(refused.as_deref(), Some(TOO_LARGE));
            assert!(peak < 16 << 20, "{peak} bytes");
        }
        Ok(())
    });
}

/// Of one that is too large alone, with a filter too.
const ONE_TOO_LARGE: &str = "one entry of the list is larger than 64 MiB by itself, so it cannot be \
                             read, with or without a filter";

const NODE_TOO_LARGE: &str = "the answer is larger than 64 MiB; a filter makes it smaller";

/// The three reads of one node: its services, as a map and as a list, and its checks.
fn reads_of_node(node: &str, filter: &str) -> [Request; 3] {
    let of_node = || {
        Box::new(NodeSpecificRequest {
            node: node.into(),
            filter: filter.into(),
            ..NodeSpecificRequest::default()
        })
    };
    [
        Request::CatalogNodeServices(of_node()),
        Request::CatalogNodeServiceList(of_node()),
        Request::HealthNodeChecks(of_node()),
    ]
}

/// Registers `ids` as services on `node`, or as checks if `service` is empty, each with `text` bytes
/// in a tag or in `Output`.
async fn many(s: &Server, node: &str, service: &str, ids: Range<usize>, text: usize) -> Result {
    // A write holds 2000 small ones, or some 4 MB.
    let part = (4_000_000 / (text + 500)).min(2000);
    for from in ids.clone().step_by(part) {
        let ids = from..ids.end.min(from + part);
        if service.is_empty() {
            let checks = ids.map(|i| HealthCheck {
                node: node.into(),
                check_id: format!("c{i:06}"),
                status: "passing".into(),
                output: "o".repeat(text),
                ..HealthCheck::default()
            });
            let request = RegisterRequest {
                node: node.into(),
                address: "192.0.2.1".into(),
                checks: Some(checks.collect()),
                ..RegisterRequest::default()
            };
            s.propose(raw(0, &enc(&request))).await?;
            continue;
        }
        for i in ids {
            let one = NodeService {
                id: format!("{service}{i:06}"),
                service: service.into(),
                tags: Some(vec!["v".repeat(text)]),
                ..NodeService::default()
            };
            let done = s.propose(with_service(node, one)).await?;
            assert!(matches!(done.applied, Applied::None), "{:?}", done.applied);
        }
    }
    Ok(())
}

/// The entry that registers `service` on `node`.
fn with_service(node: &str, service: NodeService) -> Vec<u8> {
    let request = RegisterRequest {
        node: node.into(),
        address: "192.0.2.1".into(),
        service: Some(Box::new(service)),
        ..RegisterRequest::default()
    };
    raw(0, &enc(&request))
}

// req: API-001, ARC-6
#[test]
fn a_large_answer_for_one_node_is_refused() {
    // ruling: M8-Q10
    on_leader(async |s| {
        // One service that is too large alone. No write is as long: it comes by a restore.
        let tags = NodeService {
            id: "t".into(),
            service: "t".into(),
            tags: Some(vec!["t".repeat(100); 700_000]),
            ..NodeService::default()
        };
        let mut fsm = Fsm::new();
        fsm.apply(1, 0, &with_service("tags", tags)).unwrap();
        s.restore(support::archive_of(1, &fsm)).await?;
        drop(fsm);
        many(&s, "checks", "", 0..200_000, 0).await?;
        many(&s, "services", "x", 0..80, 1 << 20).await?;
        // 12 MB between servers and 72 MB as JSON: a tag of no byte has one there, three as JSON and 24
        // in memory, so to count the bytes between servers alone would let 60 million of them through.
        for i in 0..4 {
            let escaped = NodeService {
                id: format!("j{i}"),
                service: "j".into(),
                tags: Some(vec!["\u{1}".repeat(3_000_000)]),
                ..NodeService::default()
            };
            s.propose(with_service("json", escaped)).await?;
        }
        let [_, _, checks] = reads_of_node("checks", "");
        let [services, list, _] = reads_of_node("services", "");
        let [one, one_list, _] = reads_of_node("tags", "");
        let [json, json_list, _] = reads_of_node("json", "");
        // A filter would copy the service first (ruling M8-Q23).
        let [filtered, filtered_list, _] = reads_of_node("tags", "ID == none");
        let alone = [one, one_list, filtered, filtered_list].map(|r| (r, ONE_TOO_LARGE));
        let all = [checks, services, list, json, json_list].map(|r| (r, NODE_TOO_LARGE));
        for (request, text) in alone.into_iter().chain(all) {
            let method = request.method();
            let _profiler = dhat::Profiler::builder().testing().build();
            let refused = called(&s, request).await.err();
            let peak = dhat::HeapStats::get().max_bytes;
            assert_eq!(refused.as_deref(), Some(text), "{method:?}");
            assert!(peak < 16 << 20, "{method:?}: {peak} bytes");
        }
        // The way out.
        let [_, _, one] = reads_of_node("checks", "CheckID == c000007");
        let one: IndexedHealthChecks = called(&s, one).await?.decode(&Permit::default())?;
        assert_eq!(one.health_checks.map(|c| c.len()), Some(1));
        let [map, list, _] = reads_of_node("services", "ID == x000007");
        let map: IndexedNodeServices = called(&s, map).await?.decode(&Permit::default())?;
        let map = map.node_services.and_then(|n| n.services);
        assert_eq!(map.map(|l| l.len()), Some(1));
        let list: IndexedNodeServiceList = called(&s, list).await?.decode(&Permit::default())?;
        assert_eq!(list.node_services.services.map(|l| l.len()), Some(1));
        Ok(())
    });
}

// req: API-001, WIRE-004, ARC-6
#[test]
fn leader_and_follower_limit_the_answer_for_one_node_alike() {
    // ruling: M8-Q10
    let mut sim = sim(600);
    let c = Cluster::start(&mut sim, 3, &Opts::default());
    sim.client("test", async move {
        c.started().await?;
        let l = c.wait_leader(&c.all()).await?;
        let leader = c.server(l).unwrap();
        let follower = c.server(if l == 1 { 2 } else { 1 }).unwrap();
        // 63 MiB of checks and as much of services, then 65.
        many(&leader, "a", "", 0..63, 1 << 20).await?;
        many(&leader, "a", "x", 0..63, 1 << 20).await?;
        for request in reads_of_node("a", "") {
            let method = request.method();
            let there = called(&leader, request.clone()).await?.len();
            let here = called(&follower, request).await?.len();
            assert_eq!(there, here, "{method:?}");
            assert!((63 << 20..64 << 20).contains(&here), "{method:?}: {here}");
        }
        many(&leader, "a", "", 63..65, 1 << 20).await?;
        many(&leader, "a", "x", 63..65, 1 << 20).await?;
        for request in reads_of_node("a", "") {
            let method = request.method();
            let there = called(&leader, request.clone()).await.err();
            assert_eq!(there.as_deref(), Some(NODE_TOO_LARGE), "{method:?}");
            // rpc.md §9.4: the prefix of a forwarded call.
            let text = format!("rpc error making call: {NODE_TOO_LARGE}");
            let here = called(&follower, request).await.err();
            assert_eq!(here, Some(text), "{method:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// The reads that answer checks, those of the instances of `x` among them, from `min_query_index` on
/// for 5 s.
fn reads_of_checks(min_query_index: u64) -> Vec<Request> {
    let max_query_time = 5_000_000_000;
    let of_service = || {
        Box::new(ServiceSpecificRequest {
            min_query_index,
            max_query_time,
            ..*of_service("x", 0)
        })
    };
    vec![
        Request::HealthServiceNodes(of_service()),
        Request::HealthServiceChecks(of_service()),
        Request::HealthNodeChecks(Box::new(NodeSpecificRequest {
            node: "a".into(),
            min_query_index,
            max_query_time,
            ..NodeSpecificRequest::default()
        })),
        Request::HealthChecksInState(Box::new(ChecksInStateRequest {
            state: "any".into(),
            min_query_index,
            max_query_time,
            ..ChecksInStateRequest::default()
        })),
    ]
}

// req: ARC-3, ARC-6, CAT-003, PQ-001
#[test]
fn a_read_of_many_checks_takes_nothing_while_it_waits() {
    on_leader(async |s| {
        // 20 000 checks of the node and as many of its one instance.
        node(&s, "a", 0, (0, ""), (1, "x")).await?;
        for (of, service_id) in ["", "x0000"].into_iter().enumerate() {
            for part in 0..10 {
                let checks = (0..2000).map(|i| HealthCheck {
                    node: "a".into(),
                    check_id: format!("c-{of}-{part}-{i}"),
                    status: "passing".into(),
                    service_id: service_id.into(),
                    ..HealthCheck::default()
                });
                let request = RegisterRequest {
                    node: "a".into(),
                    skip_node_update: true,
                    checks: Some(checks.collect()),
                    ..RegisterRequest::default()
                };
                s.propose(raw(0, &enc(&request))).await?;
            }
        }
        let (second, mut failed) = (Duration::from_secs(1), Vec::new());
        let mut permits = Vec::new();
        for _ in 0..4 {
            permits.push(Permit::acquire(true).await);
        }
        // For a permit: nothing is copied, listed or counted before, which would be megabytes.
        for request in reads_of_checks(0).into_iter().chain([execute("x", 0)]) {
            let method = request.method();
            let _profiler = dhat::Profiler::builder().testing().build();
            let waits = tokio::time::timeout(second, called(&s, request)).await;
            let took = dhat::HeapStats::get().total_bytes;
            if waits.is_ok() || took > 400_000 {
                failed.push(format!(
                    "{method:?}: waits {}, {took} bytes",
                    waits.is_err()
                ));
            }
        }
        drop(permits);
        // For a change: 100 of them hold no list, which would be 160 kB in each.
        for request in reads_of_checks(1 << 20) {
            let method = request.method();
            let _profiler = dhat::Profiler::builder().testing().build();
            let blocked: Vec<_> = (0..100)
                .map(|_| {
                    let (s, request) = (s.clone(), request.clone());
                    tokio::spawn(async move { called(&s, request).await.is_ok() })
                })
                .collect();
            tokio::time::sleep(second).await;
            let held = dhat::HeapStats::get().curr_bytes;
            assert!(blocked.iter().all(|b| !b.is_finished()), "{method:?}");
            if held > 2 << 20 {
                failed.push(format!("{method:?}: 100 blocked ones hold {held} bytes"));
            }
            for b in blocked {
                b.abort();
            }
        }
        assert!(failed.is_empty(), "{failed:#?}");
        // And they do answer with every check: at once, after a change, and when their time is over.
        let index = async |request| -> std::result::Result<u64, String> {
            let reply = called(&s, request).await?;
            assert!(reply.len() > 20_000 * 100, "{}", reply.len());
            Ok(reply.decode::<QueryMeta>(&Permit::default())?.index)
        };
        index(execute("x", 0)).await?;
        for (i, request) in reads_of_checks(0).into_iter().enumerate() {
            let method = request.method();
            let before = index(request).await?;
            let start = tokio::time::Instant::now();
            let again = || reads_of_checks(before).swap_remove(i);
            assert_eq!(index(again()).await?, before, "{method:?}");
            assert!(start.elapsed() >= Duration::from_secs(5), "{method:?}");
            let change = RegisterRequest {
                node: "a".into(),
                skip_node_update: true,
                check: Some(Box::new(HealthCheck {
                    node: "a".into(),
                    check_id: "c-1-0-0".into(),
                    status: "passing".into(),
                    service_id: "x0000".into(),
                    output: format!("{method:?}"),
                    ..HealthCheck::default()
                })),
                ..RegisterRequest::default()
            };
            let start = tokio::time::Instant::now();
            let write = async {
                tokio::time::sleep(second).await;
                s.propose(raw(0, &enc(&change))).await
            };
            let (after, written) = tokio::join!(index(again()), write);
            written?;
            assert!(after? > before, "{method:?}");
            assert!(start.elapsed() < Duration::from_secs(3), "{method:?}");
        }
        Ok(())
    });
}

// req: ARC-6, KV-001, CAT-001
#[test]
fn a_blocked_read_keeps_no_long_list_of_names() {
    on_leader(async |s| {
        // 2 MB of keys, and as much of tags.
        for i in 0..4000 {
            let set = KVSRequest {
                op: "set".into(),
                dir_ent: DirEntry {
                    key: format!("k/{i:0500}"),
                    ..DirEntry::default()
                },
                ..KVSRequest::default()
            };
            s.propose(raw(2, &enc(&set))).await?;
        }
        let tagged = RegisterRequest {
            node: "a".into(),
            address: "192.0.2.1".into(),
            service: Some(Box::new(NodeService {
                service: "x".into(),
                tags: Some((0..4000).map(|i| format!("{i:0500}")).collect()),
                ..NodeService::default()
            })),
            ..RegisterRequest::default()
        };
        s.propose(raw(0, &enc(&tagged))).await?;
        // And nodes: a list of them has 8 bytes for each, so it is counted for more reads.
        for part in 0..5 {
            let ops = (0..4000).map(|i| TxnOp {
                node: Some(Box::new(TxnNodeOp {
                    verb: "set".into(),
                    node: Node {
                        node: format!("n-{part}-{i}"),
                        address: "192.0.2.1".into(),
                        ..Node::default()
                    },
                })),
                ..TxnOp::default()
            });
            let nodes = TxnRequest {
                ops: Some(ops.collect()),
                ..TxnRequest::default()
            };
            s.propose(raw(8, &enc(&nodes))).await?;
        }
        let reads = |min_query_index| {
            [
                Request::CatalogListNodes(Box::new(DCSpecificRequest {
                    min_query_index,
                    max_query_time: 5_000_000_000,
                    ..DCSpecificRequest::default()
                })),
                Request::KvsListKeys(Box::new(KeyListRequest {
                    prefix: "k/".into(),
                    min_query_index,
                    max_query_time: 5_000_000_000,
                    ..KeyListRequest::default()
                })),
                Request::CatalogListServices(Box::new(DCSpecificRequest {
                    min_query_index,
                    max_query_time: 5_000_000_000,
                    ..DCSpecificRequest::default()
                })),
            ]
        };
        let mut failed = Vec::new();
        for request in reads(1 << 20) {
            let method = request.method();
            let _profiler = dhat::Profiler::builder().testing().build();
            let mut blocked = tokio::task::JoinSet::new();
            for _ in 0..10 {
                let (s, request) = (s.clone(), request.clone());
                blocked.spawn(async move { called(&s, request).await.is_ok() });
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            let held = dhat::HeapStats::get().curr_bytes;
            assert_eq!(blocked.len(), 10, "{method:?}");
            if held > 1 << 20 {
                failed.push(format!("{method:?}: 10 blocked ones hold {held} bytes"));
            }
        }
        assert!(failed.is_empty(), "{failed:#?}");
        // When their time is over they answer all the same.
        for (now, later) in reads(0).into_iter().zip(reads(1 << 20)) {
            let (now, later) = (called(&s, now).await?, called(&s, later).await?);
            assert!(now.len() > 2_000_000, "{}", now.len());
            assert_eq!(now.len(), later.len());
        }
        Ok(())
    });
}

// req: CAT-003, PQ-001, ARC-3
#[test]
fn the_checks_of_a_node_are_judged_once() {
    on_leader(async |s| {
        node(&s, "a", 0, (1000, "critical"), (1000, "ill")).await?;
        node(&s, "b", 0, (1000, "passing"), (1000, "well")).await?;
        let cases = [
            (Request::HealthServiceNodes(of_service("ill", 2)), 0),
            (execute("ill", 0), 0),
            (execute("well", 1), 1),
        ];
        for (request, instances) in cases {
            let method = request.method();
            let _profiler = dhat::Profiler::builder().testing().build();
            let reply = called(&s, request).await?;
            let blocks = dhat::HeapStats::get().total_blocks;
            let found = if method == unsu_rpc::Method::HealthServiceNodes {
                let all: IndexedCheckServiceNodes = reply.decode(&Permit::default())?;
                all.nodes
            } else {
                let all: PreparedQueryExecuteResponse = reply.decode(&Permit::default())?;
                all.nodes
            };
            assert_eq!(found.map_or(0, |n| n.len()), instances, "{method:?}");
            // Once for each check of each instance they would be a million and more.
            assert!(blocks < 100_000, "{method:?}: {blocks} allocations");
        }
        Ok(())
    });
}
