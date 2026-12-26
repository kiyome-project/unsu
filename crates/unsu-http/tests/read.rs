//! Blocking, stale and consistent reads and their headers (http-api.md §3.2, §3.4, §9.5, §9.6,
//! §9.10), on `/v1/catalog/nodes` and `/v1/health/service/web`.
#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only crate

mod common;

use std::time::Duration;

use axum::http::{HeaderValue, Uri, header};
use common::support::{
    Cluster, Opts, coordinate_batch, host, isolate, kv_set, sim, wait_until, within,
};
use common::{
    Answer, DC, Host, Three, blocked, get, on_host, on_three, put, register, request, send,
};
use serde_json::{Value, json};
use tokio::time::Instant;
use unsu_structs::CoordinateCoordinate;

const NODES: &str = "/v1/catalog/nodes";
const WEB: &str = "/v1/health/service/web";
const AT_ONCE: Duration = Duration::from_millis(100);

fn web(node: &str) -> Value {
    json!({ "Node": node, "Address": "192.0.2.51", "Service": { "Service": "web" } })
}

/// Registers the service `web` on `ext-1`, on both servers when this returns.
async fn with_web(t: &Three) {
    register(&t.leader.server, web("ext-1")).await;
    t.converged().await;
}

fn consistency(a: &Answer) -> &str {
    a.header("x-consul-effective-consistency").unwrap()
}

/// `X-Consul-Lastcontact`, in milliseconds.
fn contact(a: &Answer) -> u64 {
    let ms = a.header("x-consul-lastcontact").unwrap();
    ms.parse().unwrap()
}

/// `X-Consul-Query-Backend` and `X-Consul-Knownleader`.
fn backend(a: &Answer) -> (&str, &str) {
    let header = |name| a.header(name).unwrap();
    (
        header("x-consul-query-backend"),
        header("x-consul-knownleader"),
    )
}

/// The answer to a read that is a 200.
async fn ok(host: &Host, path: &str) -> Answer {
    let a = get(&host.app, path).await;
    assert_eq!(a.status, 200, "{path}: {}", a.text());
    a
}

// req: API-004, API-006
#[test]
fn read_headers_by_mode() {
    on_three("", async |t| {
        with_web(&t).await;
        for host in [&t.leader, &t.follower] {
            for path in [NODES, WEB] {
                for (mode, want) in [
                    ("", "leader"),
                    ("?consistent", "consistent"),
                    ("?stale", "stale"),
                ] {
                    let a = ok(host, &format!("{path}{mode}")).await;
                    assert_eq!(consistency(&a), want, "{path}{mode}");
                    // http-api.md §3.2.
                    assert_eq!(backend(&a), ("blocking-query", "true"), "{path}{mode}");
                    assert!(a.index() > 1, "{path}{mode}");
                    let most = if want == "stale" { 1_000 } else { 0 };
                    assert!(contact(&a) <= most, "{path}{mode}: {}", contact(&a));
                }
            }
        }
    });
}

// req: API-006
#[test]
fn max_stale_falls_back_to_the_leader() {
    on_three("", async |t| {
        with_web(&t).await;
        // http-api.md §9.10; ruling: M5-Q9.
        for (path, again) in [(NODES, "leader"), (WEB, "stale")] {
            let a = ok(&t.follower, &format!("{path}?stale&max_stale=1ns")).await;
            assert_eq!((consistency(&a), contact(&a)), (again, 0), "{path}");
            assert_eq!(backend(&a), ("blocking-query", "true"), "{path}");
            for query in ["stale&max_stale=10s", "max_stale=10s"] {
                let a = ok(&t.follower, &format!("{path}?{query}")).await;
                assert_eq!(consistency(&a), "stale", "{path}?{query}");
            }
        }
    });
}

/// Waits until the server's Raft names no leader.
async fn no_leader(host: &Host) {
    let metrics = host.server.metrics();
    let none = || metrics.borrow().current_leader.is_none();
    wait_until("no leader", none).await.unwrap();
}

/// Runs `test` with a follower that started again from its snapshot, cut off from the others,
/// which know `ext-2` since.
fn on_restarted<T: Future<Output = ()> + 'static>(
    hcl: &'static str,
    test: impl FnOnce(Host) -> T + 'static,
) {
    let hcl = format!("raft_snapshot_threshold = 10\nraft_trailing_logs = 0\n{hcl}");
    on_three(&hcl.clone(), async move |t| {
        with_web(&t).await;
        let [leader, behind, third] = t.numbers;
        t.cluster.purge(&t.numbers).await.unwrap();
        t.cluster.crash(behind);
        wait_until("the stop", || t.cluster.server(behind).is_none())
            .await
            .unwrap();
        register(&t.leader.server, web("ext-2")).await;
        isolate(behind, &[leader, third]);
        // The API runs on the host of the test, so what it forwards leaves from there.
        for i in [leader, third] {
            turmoil::partition("test", host(i));
        }
        t.cluster.restart(behind);
        wait_until("the start", || t.cluster.server(behind).is_some())
            .await
            .unwrap();
        test(Host::new(&t.cluster, behind, &format!("{DC}{hcl}"))).await;
    });
}

/// A stale read without a bound: from the snapshot, by a server that knows no leader.
async fn stale_without_a_leader(host: &Host) {
    let a = ok(host, &format!("{NODES}?stale")).await;
    assert_eq!((contact(&a), backend(&a).1), (0, "false"));
    assert!(a.text().contains("ext-1") && !a.text().contains("ext-2"));
}

// req: API-006
#[test]
fn an_unknown_age_is_above_any_bound() {
    // ruling: M5-Q9.
    on_restarted("", async |host| {
        // Raft still names the leader from before, so the second read is sent there.
        stale_without_a_leader(&host).await;
        let a = get(&host.app, &format!("{NODES}?stale&max_stale=1h")).await;
        assert_eq!(a.status, 500, "{}", a.text());

        no_leader(&host).await;
        stale_without_a_leader(&host).await;
        for path in [NODES, WEB] {
            for bound in ["1ns", "1h"] {
                let a = get(&host.app, &format!("{path}?stale&max_stale={bound}")).await;
                assert_eq!((a.status.as_u16(), a.text()), (500, "No cluster leader"));
            }
        }
    });
    on_restarted("discovery_max_stale = \"1h\"\n", async |host| {
        no_leader(&host).await;
        for path in [NODES, WEB] {
            let a = get(&host.app, path).await;
            assert_eq!((a.status.as_u16(), a.text()), (500, "No cluster leader"));
        }
    });
}

// req: API-006
#[test]
fn votes_are_no_contact() {
    let mut sim = sim(120);
    let opts = Opts {
        hcl: DC.into(),
        ..Opts::default()
    };
    let c = Cluster::start(&mut sim, 4, &opts);
    let driver = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let others: Vec<_> = c.all().into_iter().filter(|i| *i != leader).collect();
        c.crash(leader);
        c.crash(others[0]);
        // Two are left, without a quorum. Both are asked: often only one asks for votes.
        let left = [1, 2].map(|i| Host::new(&c, others[i], DC));
        for host in &left {
            no_leader(host).await;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        for host in &left {
            // ruling: M5-Q9; rpc.md §9.3: since it last heard from a leader.
            let before = contact(&ok(host, &format!("{NODES}?stale")).await);
            let a = get(&host.app, &format!("{NODES}?stale&max_stale=5s")).await;
            assert_eq!((a.status.as_u16(), a.text()), (500, "No cluster leader"));
            tokio::time::sleep(Duration::from_secs(2)).await;
            let after = contact(&ok(host, &format!("{NODES}?stale")).await);
            // The refused read held for 7 s.
            assert!(
                before >= 5_000 && after >= before + 9_000,
                "{before}, {after}"
            );
        }
        Ok(())
    });
    driver.run(&mut sim);
}

// req: API-006
#[test]
fn a_leader_without_its_quorum_is_none() {
    on_three("", async |t| {
        with_web(&t).await;
        let [leader, others @ ..] = t.numbers;
        isolate(leader, &others);
        // ruling: M5-Q38: past openraft's lease of 2 s.
        tokio::time::sleep(Duration::from_secs(3)).await;
        let a = ok(&t.leader, &format!("{NODES}?stale")).await;
        assert_eq!(backend(&a), ("blocking-query", "false"));
        assert!(contact(&a) >= 2_000, "{}", contact(&a));
        for query in ["", "?stale&max_stale=1s"] {
            let a = get(&t.leader.app, &format!("{NODES}{query}")).await;
            assert_eq!((a.status.as_u16(), a.text()), (500, "No cluster leader"));
        }
    });
}

// req: API-006, ARC-6
#[test]
fn a_large_answer_read_again_needs_no_second_permit() {
    on_three("", async |t| {
        let large = "x".repeat(500);
        for i in 0..200 {
            let node =
                json!({"Node": format!("n{i}"), "Address": "192.0.2.1", "NodeMeta": {"m": large}});
            register(&t.leader.server, node).await;
        }
        t.converged().await;
        // ruling: M5-Q43: one permit is free, for the reply that is thrown away and then for the
        // leader's.
        let mut held = Vec::new();
        for _ in 0..3 {
            held.push(unsu_server::Permit::acquire(true).await);
        }
        let path = format!("{NODES}?stale&max_stale=1ns");
        let answer = tokio::time::timeout(Duration::from_secs(5), ok(&t.follower, &path)).await;
        let answer = answer.unwrap();
        assert!(answer.body.len() > unsu_server::LARGE + 10_000);
        assert_eq!(consistency(&answer), "leader");
    });
}

// req: API-006
#[test]
fn discovery_max_stale_makes_reads_stale() {
    on_three("discovery_max_stale = \"10s\"\n", async |t| {
        with_web(&t).await;
        // http-api.md §9.10.
        for host in [&t.leader, &t.follower] {
            for path in [NODES, WEB] {
                for (query, want) in [
                    ("", "stale"),
                    ("index=1&wait=1s", "stale"),
                    ("max_stale=0s", "stale"),
                    ("consistent", "consistent"),
                    ("cached", "leader"),
                ] {
                    let a = ok(host, &format!("{path}?{query}")).await;
                    assert_eq!(consistency(&a), want, "{path}?{query}");
                }
            }
        }
    });
    on_three("discovery_max_stale = \"1ns\"\n", async |t| {
        with_web(&t).await;
        for (query, want) in [
            ("", "leader"),
            ("stale", "stale"),
            ("max_stale=10s", "stale"),
        ] {
            let a = ok(&t.follower, &format!("{NODES}?{query}")).await;
            assert_eq!(consistency(&a), want, "{query}");
        }
    });
}

// req: API-004, BQ-1
#[test]
fn health_service_says_streaming() {
    on_three("", async |t| {
        with_web(&t).await;
        for host in [&t.leader, &t.follower] {
            // http-api.md §9.5.
            for (path, want) in [
                ("/v1/health/service/web?index=1", ("streaming", "false")),
                ("/v1/health/service/web?cached", ("streaming", "false")),
                ("/v1/health/service/web?index=0", ("blocking-query", "true")),
                (WEB, ("blocking-query", "true")),
                ("/v1/catalog/nodes?index=1", ("blocking-query", "true")),
                ("/v1/catalog/nodes?cached", ("blocking-query", "true")),
            ] {
                assert_eq!(backend(&ok(host, path).await), want, "{path}");
            }
        }
        // http-api.md §3.2: contact 0, also where the same read without `index` shows an age.
        for query in ["index=1", "cached"] {
            while contact(&ok(&t.follower, &format!("{WEB}?stale")).await) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let a = ok(&t.follower, &format!("{WEB}?stale&{query}")).await;
            assert_eq!((consistency(&a), contact(&a)), ("stale", 0), "{query}");
        }
    });
}

// req: API-006
#[test]
fn max_stale_fallback_does_not_wait_twice() {
    on_three("", async |t| {
        with_web(&t).await;
        let index = ok(&t.follower, NODES).await.index();
        let start = Instant::now();
        let path = format!("{NODES}?stale&max_stale=1ns&index={index}&wait=2s");
        let a = ok(&t.follower, &path).await;
        // ruling: M5-Q9.
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(2), "{took:?}");
        assert!(took <= Duration::from_millis(2_200), "{took:?}");
        assert_eq!((consistency(&a), a.index()), ("leader", index));
    });
}

// req: API-004, API-006
#[test]
fn cached_is_a_miss() {
    on_host("", async |host| {
        register(&host.server, web("ext-1")).await;
        // http-api.md §9.5; ruling: M5-Q8.
        for path in [
            "/v1/catalog/datacenters",
            "/v1/catalog/services",
            "/v1/catalog/service/web",
            WEB,
        ] {
            assert_eq!(ok(&host, path).await.header("x-cache"), None, "{path}");
            let cached = || request("GET", &format!("{path}?cached"));
            let mut again = cached();
            let minute = HeaderValue::from_static("max-age=60");
            again.headers_mut().insert(header::CACHE_CONTROL, minute);
            for request in [cached(), again] {
                let a = send(&host.app, request).await;
                assert_eq!((a.status.as_u16(), a.header("age")), (200, None), "{path}");
                assert_eq!(a.header("x-cache"), Some("MISS"), "{path}");
            }
        }
        // http-api.md §9.5.
        for path in ["/v1/catalog/services", "/v1/catalog/service/web", WEB] {
            let a = get(&host.app, &format!("{path}?cached&filter=Nope==1")).await;
            assert_eq!((a.status.as_u16(), a.header("x-cache")), (500, None));
        }
        for path in [
            NODES,
            "/v1/catalog/node/ext-1",
            "/v1/catalog/node-services/ext-1",
            "/v1/health/node/ext-1",
            "/v1/health/checks/web",
            "/v1/health/state/any",
        ] {
            let a = ok(&host, &format!("{path}?cached")).await;
            assert_eq!(a.header("x-cache"), None, "{path}");
        }
    });
}

// req: API-004, BQ-1
#[test]
fn blocking_read_wakes_on_its_table() {
    on_three("", async |t| {
        with_web(&t).await;
        for (host, node) in [(&t.leader, "ext-2"), (&t.follower, "ext-3")] {
            let index = ok(host, NODES).await.index();
            let path = format!("{NODES}?index={index}&wait=30s");
            let read = blocked(&host.app, &path, &t.leader.server).await;
            // http-api.md §3.4.2.
            let all = t.cluster.all();
            let set = kv_set("k", node.as_bytes().to_vec());
            t.cluster.propose(&all, set).await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(!read.is_finished());
            register(&t.leader.server, web(node)).await;
            let a = tokio::time::timeout(AT_ONCE, read).await.unwrap().unwrap();
            assert!(a.index() > index);
            assert!(a.text().contains(node), "{}", a.text());
        }
    });
}

// req: API-004, BQ-1
#[test]
fn index_zero_never_waits() {
    on_three("", async |t| {
        with_web(&t).await;
        for path in [NODES, WEB] {
            // http-api.md §9.10.
            for index in ["index=0&wait=30s", "index=&wait=30s"] {
                let start = Instant::now();
                ok(&t.follower, &format!("{path}?{index}")).await;
                assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
            }
        }
    });
}

// req: API-004, BQ-1
#[test]
fn index_ahead_waits_the_whole_wait() {
    on_three("", async |t| {
        with_web(&t).await;
        for path in [NODES, WEB] {
            let index = ok(&t.leader, path).await.index();
            let start = Instant::now();
            let ahead = format!("{path}?index=18446744073709551615&wait=1s");
            let a = ok(&t.leader, &ahead).await;
            // http-api.md §3.4, §3.4.1: up to 1/16 more.
            let took = start.elapsed();
            assert!(took >= Duration::from_secs(1), "{took:?}");
            assert!(took <= Duration::from_micros(1_062_500), "{took:?}");
            assert_eq!(a.index(), index, "{path}");
        }
    });
}

// req: API-004
#[test]
fn index_out_of_range_is_400() {
    on_host("", async |host| {
        for path in [NODES, WEB] {
            let a = get(&host.app, &format!("{path}?index=18446744073709551616")).await;
            assert_eq!((a.status.as_u16(), a.text()), (400, "Invalid index"));
            // http-api.md §3.4: with the headers of every route only.
            assert_eq!(a.header("x-consul-index"), None);
            assert_eq!(a.header("x-consul-query-backend"), None);
        }
    });
}

// req: API-004, ARC-6
#[test]
fn dropped_client_ends_the_blocking_read() {
    on_three("", async |t| {
        with_web(&t).await;
        let (l, f) = (&t.leader.server, &t.follower.server);
        let index = ok(&t.follower, NODES).await.index();
        let path = format!("{NODES}?index={index}&wait=30s");
        let read = blocked(&t.follower.app, &path, l).await;
        assert_eq!(f.detached_reads(), 1);
        read.abort();
        within(Duration::from_secs(1), "the read to end", || {
            f.detached_reads() == 0 && l.blocking_reads() == 0
        })
        .await
        .unwrap();
    });
}

// req: API-006
#[test]
fn reads_without_a_leader() {
    on_three("", async |t| {
        with_web(&t).await;
        let Three {
            cluster,
            leader,
            follower,
            numbers,
        } = t;
        drop(leader);
        cluster.crash(numbers[0]);
        cluster.crash(numbers[2]);
        no_leader(&follower).await;
        let start = Instant::now();
        let a = get(&follower.app, NODES).await;
        assert_eq!((a.status.as_u16(), a.text()), (500, "No cluster leader"));
        // rpc.md §9.3: `performance.rpc_hold_timeout`, 7 s.
        let took = start.elapsed();
        assert!(took >= Duration::from_secs(7), "{took:?}");
        assert!(took <= Duration::from_millis(7_100), "{took:?}");
        let start = Instant::now();
        let a = ok(&follower, &format!("{NODES}?stale")).await;
        assert!(start.elapsed() <= AT_ONCE, "{:?}", start.elapsed());
        assert_eq!(backend(&a), ("blocking-query", "false"));
        assert!(contact(&a) > 0 && a.text().contains("ext-1"));
    });
}

// req: API-003, API-004
#[test]
fn errors_carry_the_headers_of_their_kind() {
    const HEADERS: [&str; 4] = [
        "x-consul-index",
        "x-consul-knownleader",
        "x-consul-lastcontact",
        "x-consul-query-backend",
    ];
    on_three("", async |t| {
        with_web(&t).await;
        // http-api.md §3.3, §9.6.
        let selector =
            "Failed to create boolean expression evaluator: Selector \"Nope\" is not valid";
        let forwarded = format!("rpc error making call: {selector}");
        for (host, filtered) in [(&t.leader, selector), (&t.follower, &*forwarded)] {
            for (path, want) in [
                (
                    NODES,
                    [Some("1"), Some("false"), Some("0"), Some("blocking-query")],
                ),
                (WEB, [None; 4]),
            ] {
                for (query, text) in [
                    ("dc=nope", "No path to datacenter"),
                    ("filter=Nope==1", filtered),
                    ("filter=Nope==1&stale", selector),
                ] {
                    let a = get(&host.app, &format!("{path}?{query}")).await;
                    assert_eq!((a.status.as_u16(), a.text()), (500, text), "{path}?{query}");
                    assert_eq!(HEADERS.map(|h| a.header(h)), want, "{path}?{query}");
                    assert_eq!(a.header("x-consul-effective-consistency"), None);
                }
            }
        }
    });
}

/// The reads of the server that have no bound and name no consistency.
const PLAIN: [&str; 8] = [
    "/v1/kv/a",
    "/v1/kv/?recurse",
    "/v1/kv/?keys",
    "/v1/session/list",
    "/v1/session/info/00000000-0000-4000-8000-0000000000ff",
    "/v1/session/node/ext-1",
    "/v1/coordinate/nodes",
    "/v1/coordinate/node/ext-1",
];

/// Each of [`PLAIN`] is a 200 after this.
async fn with_plain(host: &Host) {
    register(&host.server, web("ext-1")).await;
    put(&host.server, "a", 0, b"old").await;
    let coord = CoordinateCoordinate {
        vec: Some(vec![0.0; 8]),
        ..CoordinateCoordinate::default()
    };
    let entry = coordinate_batch(&[("ext-1", coord)]);
    host.server.propose(entry).await.unwrap();
}

fn with_query(path: &str, query: &str) -> String {
    let separator = if path.contains('?') { '&' } else { '?' };
    format!("{path}{separator}{query}")
}

// req: API-004, API-006
#[test]
fn plain_reads_name_no_consistency() {
    on_three("", async |t| {
        with_plain(&t.leader).await;
        t.converged().await;
        for host in [&t.leader, &t.follower] {
            for path in PLAIN {
                // `pretty`: a default read.
                for mode in [
                    "pretty",
                    "stale",
                    "consistent",
                    "cached",
                    "index=1&wait=10ms",
                ] {
                    let path = with_query(path, mode);
                    let a = ok(host, &path).await;
                    // http-api.md §3.2.
                    for header in ["x-consul-effective-consistency", "x-cache"] {
                        assert_eq!(a.header(header), None, "{path}");
                    }
                    assert_eq!(backend(&a), ("blocking-query", "true"), "{path}");
                }
            }
            let a = ok(host, "/v1/coordinate/datacenters?cached").await;
            assert_eq!(a.header("x-cache"), None);
        }
    });
}

// req: API-006
#[test]
fn max_stale_and_discovery_max_stale_are_ignored() {
    on_three("discovery_max_stale = \"1ns\"\n", async |t| {
        with_plain(&t.leader).await;
        t.converged().await;
        // ruling: M5-Q9: the leader answers a default read, on the follower too.
        put(&t.leader.server, "a", 0, b"new").await;
        assert_eq!(ok(&t.follower, "/v1/kv/a?raw").await.text(), "new");
        t.converged().await;

        let [leader, follower, third] = t.numbers;
        isolate(follower, &[leader, third]);
        no_leader(&t.follower).await;
        put(&t.leader.server, "a", 0, b"newer").await;
        for path in PLAIN {
            let a = ok(&t.follower, &with_query(path, "stale&max_stale=1ns")).await;
            assert!(contact(&a) > 0, "{path}");
            let a = get(&t.follower.app, path).await;
            assert_eq!((a.status.as_u16(), a.text()), (500, "No cluster leader"));
        }
        let a = ok(&t.follower, "/v1/kv/a?raw&max_stale=1ns").await;
        assert_eq!(a.text(), "new");
    });
}

// req: API-003, API-004
#[test]
fn session_and_coordinate_errors_carry_an_index() {
    on_host("", async |host| {
        for path in PLAIN {
            // http-api.md §9.6.
            let index = (!path.starts_with("/v1/kv/")).then_some("1");
            let a = get(&host.app, &with_query(path, "dc=nope")).await;
            let text = "No path to datacenter";
            assert_eq!((a.status.as_u16(), a.text()), (500, text), "{path}");
            assert_eq!(a.header("x-consul-index"), index, "{path}");
        }
    });
}

// req: ARC-6, API-004
#[test]
fn pretty_of_nested_json_is_capped() {
    on_host("", async |host| {
        // 64 KiB; more lists would pass the element budget of a request (ruling M4c-Q21).
        let deep = (0..200).fold(json!("0123456789"), |inner, _| json!([inner]));
        let lists = vec![deep; 160];
        let mut body = web("ext-1");
        body["Service"]["Service"] = "nested".into();
        body["Service"]["Proxy"] = json!({ "Config": { "lists": lists } });
        register(&host.server, body).await;
        let plain = ok(&host, "/v1/catalog/service/nested").await;
        assert!(plain.body.len() > 64 << 10, "{}", plain.body.len());
        // ruling: M5-Q31.
        let pretty = ok(&host, "/v1/catalog/service/nested?pretty").await;
        assert_eq!(pretty.body, plain.body);

        let services = (0..1_000).map(|i| {
            let mut body = web(&format!("n{i}"));
            body["Service"]["Tags"] = json!(["v1"]);
            body
        });
        for body in services {
            register(&host.server, body).await;
        }
        let plain = ok(&host, "/v1/catalog/service/web").await;
        let pretty = ok(&host, "/v1/catalog/service/web?pretty").await;
        assert_eq!(pretty.json().as_array().unwrap().len(), 1_000);
        assert_eq!(pretty.json(), plain.json());
        assert!(pretty.text().starts_with("[\n    {\n        \"Address\""));
    });
}

// req: API-005, ARC-6
#[test]
fn filter_limits_answer_500() {
    on_host("", async |host| {
        let nodes = async |filter: &str| get(&host.app, &format!("{NODES}?filter={filter}")).await;
        // http-api.md §3.3.
        let a = nodes("Nope%20==%201").await;
        let text = "Failed to create boolean expression evaluator: Selector \"Nope\" is not valid";
        assert_eq!((a.status.as_u16(), a.text()), (500, text));
        // `kiyome_bexpr::MAX_DEPTH` is 64.
        let nested = |n| format!("{}Node==a{}", "(".repeat(n), ")".repeat(n));
        assert_eq!(nodes(&nested(64)).await.status, 200);
        let a = nodes(&nested(65)).await;
        assert_eq!(a.status, 500);
        assert!(a.text().contains("nested too deeply"), "{}", a.text());
        // A filter of 64 KiB + 1 does not fit into a request target, so the server's own limit
        // (ruling M4c-Q141) is out of reach here. The longest that fits is read.
        let of = |target: usize| {
            let rest = NODES.len() + "?filter=Node==".len();
            format!("{NODES}?filter=Node=={}", "a".repeat(target - rest))
        };
        assert!(of(65_535).parse::<Uri>().is_err());
        assert_eq!(get(&host.app, &of(65_534)).await.text(), "[]");
        // Refused before it is compiled, which would take minutes.
        let sets = "%5Cp%7BAny%7D".repeat(65_000 / "%5Cp%7BAny%7D".len());
        let a = nodes(&format!("Node%20matches%20%60(?i)%5B{sets}%5D%60")).await;
        let text = "too many wide classes";
        assert!(a.status == 500 && a.text().contains(text), "{}", a.text());
    });
}

// req: API-004, BQ-1
#[test]
fn stopping_answers_blocked_reads() {
    on_three("", async |t| {
        with_web(&t).await;
        for host in [&t.leader, &t.follower] {
            let mut reads = Vec::new();
            for (path, says) in [
                (NODES, ("blocking-query", "true")),
                // http-api.md §9.5.
                (WEB, ("streaming", "false")),
            ] {
                let now = ok(host, path).await;
                let path = format!("{path}?index={}&wait=30s", now.index());
                let read = blocked(&host.app, &path, &t.leader.server).await;
                reads.push((now, read, says));
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(reads.iter().all(|(_, read, _)| !read.is_finished()));
            host.api.stopping().cancel();
            // ruling: M5-Q15; http-api.md §9.11.
            for (now, read, says) in reads {
                let a = tokio::time::timeout(AT_ONCE, read).await.unwrap().unwrap();
                assert_eq!((a.status.as_u16(), a.index()), (200, now.index()));
                assert_eq!(a.body, now.body);
                assert_eq!(backend(&a), says);
            }
        }
    });
}
