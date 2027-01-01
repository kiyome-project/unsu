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
    send_body,
};
use serde_json::{Value, json};
use tokio::time::Instant;
use unsu_structs::CoordinateCoordinate;
use unsu_testkit::recorded_instance;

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

/// Waits until the server knows no leader.
async fn no_leader(host: &Host) {
    let none = || host.server.leader_addr().is_none();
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
        test(Host::with_cache(&t.cluster, behind, &format!("{DC}{hcl}"))).await;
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

const SERVICES: &str = "/v1/catalog/services";
const WEB_OF_CATALOG: &str = "/v1/catalog/service/web";
const DATACENTERS: &str = "/v1/catalog/datacenters";
const QUERY: &str = "/v1/query/q/execute";

/// `X-Cache` and `Age`.
fn cache(a: &Answer) -> (Option<&str>, Option<&str>) {
    (a.header("x-cache"), a.header("age"))
}

const MISS: (Option<&str>, Option<&str>) = (Some("MISS"), None);
const NOW: (Option<&str>, Option<&str>) = (Some("HIT"), Some("0"));

/// `path?cached` with a `Cache-Control` for each of `lines`.
async fn controlled(host: &Host, path: &str, lines: &[&str]) -> Answer {
    let mut r = request("GET", &with_query(path, "cached"));
    for line in lines {
        let value = HeaderValue::from_str(line).unwrap();
        r.headers_mut().append(header::CACHE_CONTROL, value);
    }
    send(&host.app, r).await
}

/// The leader and the follower with caches, and a client agent of both; `web` is on `ext-1`, and the
/// query `q` is for it.
async fn caching(t: &Three, hcl: &str) -> [Host; 3] {
    with_web(t).await;
    let query = json!({ "Name": "q", "Service": { "Service": "web" } });
    let made = send_body(&t.leader.app, "POST", "/v1/query", query.to_string()).await;
    assert_eq!(made.status, 200, "{}", made.text());
    t.converged().await;
    let hcl = format!("{DC}{hcl}");
    let [leader, follower, _] = t.numbers;
    [
        Host::with_cache(&t.cluster, leader, &hcl),
        Host::with_cache(&t.cluster, follower, &hcl),
        Host::client(&t.cluster, leader, &[leader, follower], &hcl),
    ]
}

// req: API-004, API-006, CACHE-001
#[test]
fn cached_headers_are_the_recorded_ones() {
    on_three("", async |t| {
        let hosts = caching(&t, "").await;
        for (i, host) in hosts.iter().enumerate() {
            // cache.md §2: a filter makes no view of its own.
            let is_view = |path| path == WEB && i == 2;
            // http-api.md §9.5, cache.md §2.
            for path in [DATACENTERS, SERVICES, WEB_OF_CATALOG, WEB, QUERY] {
                let plain = ok(host, path).await;
                assert_eq!(cache(&plain), (None, None), "{path}");
                for (query, want) in [("cached", MISS), ("cached", NOW), ("cached&stale", NOW)] {
                    let what = format!("{i} {path}?{query}");
                    let a = ok(host, &format!("{path}?{query}")).await;
                    assert_eq!(cache(&a), want, "{what}");
                    assert_eq!(a.header("cache-control"), None);
                    if path == QUERY {
                        let level = if query == "cached" { "leader" } else { "stale" };
                        assert_eq!(a.json()["ConsistencyLevel"], level, "{what}");
                        assert_eq!(a.json()["Nodes"], plain.json()["Nodes"], "{what}");
                    } else {
                        assert_eq!(a.body, plain.body, "{what}");
                    }
                    if path == DATACENTERS {
                        assert_eq!(a.header("x-consul-index"), None);
                        continue;
                    }
                    assert_eq!(a.index(), plain.index(), "{what}");
                    let is_stale = query == "cached&stale";
                    assert_eq!(consistency(&a), if is_stale { "stale" } else { "leader" });
                    let want = if path == WEB {
                        ("streaming", "false")
                    } else {
                        ("blocking-query", "true")
                    };
                    assert_eq!(backend(&a), want, "{what}");
                }
            }
            // A filter makes an answer of its own, and an error has neither header, before and after
            // a hit.
            for (path, field) in [
                (SERVICES, "ServiceName"),
                (WEB_OF_CATALOG, "Node"),
                (WEB, "Node.Node"),
            ] {
                let good = format!("{path}?cached&filter={field}+!%3D+x");
                let first = if is_view(path) { NOW } else { MISS };
                assert_eq!(cache(&ok(host, &good).await), first, "{good}");
                assert_eq!(cache(&ok(host, &good).await), NOW, "{good}");
                for _ in 0..2 {
                    let a = get(&host.app, &format!("{path}?cached&filter=Nope==1")).await;
                    assert_eq!((a.status.as_u16(), cache(&a)), (500, (None, None)));
                }
            }
            // `m12/logs/d1time-1.txt`, errors: recorded at a client agent.
            let a = get(&host.app, "/v1/query/none/execute?cached").await;
            assert_eq!((a.status.as_u16(), cache(&a)), (500, (None, None)));
            for path in [
                NODES,
                "/v1/catalog/node/ext-1",
                "/v1/catalog/node-services/ext-1",
                "/v1/health/node/ext-1",
                "/v1/health/checks/web",
                "/v1/health/state/any",
                "/v1/query",
                "/v1/query/q/explain",
            ] {
                for _ in 0..2 {
                    let a = ok(host, &format!("{path}?cached")).await;
                    assert_eq!(cache(&a), (None, None), "{path}");
                }
            }
            // What is only kept grows old.
            tokio::time::sleep(Duration::from_secs(3)).await;
            for (path, age) in [
                (DATACENTERS, "3"),
                (QUERY, "3"),
                (SERVICES, "0"),
                (WEB_OF_CATALOG, "0"),
                (WEB, "0"),
            ] {
                let a = ok(host, &format!("{path}?cached")).await;
                assert_eq!(cache(&a), (Some("HIT"), Some(age)), "{i} {path}");
            }
        }
    });
}

// req: API-004, API-006, CACHE-001, CACHE-002, BQ-1
#[test]
fn a_cached_read_waits_and_wakes() {
    on_three("", async |t| {
        for host in caching(&t, "").await {
            let mut waits = Vec::new();
            // Without `?cached` it has no `Age` (http-api.md §9.5).
            for (path, query, now) in [
                (WEB_OF_CATALOG, "cached&", NOW),
                (WEB, "cached&", NOW),
                (WEB, "", (None, None)),
            ] {
                let index = ok(&host, &format!("{path}?cached")).await.index();
                let before = ok(&host, &format!("{path}?{query}index=1&wait=30s")).await;
                assert_eq!((cache(&before), before.index()), (now, index));
                let path = format!("{path}?{query}wait=30s&index=");
                waits.push((format!("{path}{index}"), path, index));
            }
            let read = |path: String| {
                let app = host.app.clone();
                tokio::spawn(async move { get(&app, &path).await })
            };
            let reads: Vec<_> = waits.iter().map(|(all, ..)| read(all.clone())).collect();
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert!(reads.iter().all(|read| !read.is_finished()));
            let node = format!("ext-{}", waits[0].2);
            register(&t.leader.server, web(&node)).await;
            let mut again = Vec::new();
            for (woken, (_, path, index)) in reads.into_iter().zip(&waits) {
                let a = tokio::time::timeout(AT_ONCE, woken).await.unwrap().unwrap();
                assert!(a.index() > *index && a.text().contains(&node), "{path}");
                again.push((read(format!("{path}{}", a.index())), a));
            }
            // ruling: M5-Q15
            tokio::time::sleep(Duration::from_secs(2)).await;
            host.api.stopping().cancel();
            for (waits, a) in again {
                let last = tokio::time::timeout(AT_ONCE, waits).await.unwrap().unwrap();
                assert_eq!(last.body, a.body);
            }
        }
    });
}

fn streams(t: &Three) -> usize {
    let of = |i: &usize| {
        t.cluster
            .server(*i)
            .map_or(0, |s| s.subscriptions().streams)
    };
    t.numbers.iter().map(of).sum()
}

// req: CACHE-002, BQ-4 (ruling M12-Q8)
#[test]
fn a_view_answers_as_the_server() {
    on_three("", async |t| {
        let [_, _, client] = caching(&t, "").await;
        let log = include_str!("../../../fixtures/server/m10/logs/b4-1.txt");
        let [mut service, mut check] = recorded_instance(log).unwrap();
        let set = |of: &mut Value, values: Value| {
            let values = values.as_object().unwrap().clone();
            of.as_object_mut().unwrap().extend(values);
        };
        set(
            &mut service,
            json!({ "ID": "web-2", "Service": "web", "Port": 0 }),
        );
        set(&mut service["Connect"], json!({ "Native": true }));
        service["Tags"] = json!(["v1", "é<&>", ""]);
        set(
            &mut check,
            json!({ "Node": "Ext-2", "CheckID": "own", "ServiceID": "web-2" }),
        );
        check["Status"] = "warning".into();
        let node = json!({ "CheckID": "up", "Status": "passing" });
        let full = json!({ "Node": "Ext-2", "Address": "192.0.2.8", "NodeMeta": { "rack": "r1" },
            "Service": service, "Checks": [check, node] });
        let put = async |body: Value| {
            let path = "/v1/catalog/register";
            let a = send_body(&t.leader.app, "PUT", path, body.to_string()).await;
            assert_eq!(a.status, 200, "{}", a.text());
        };
        put(full).await;
        register(&t.leader.server, web("ext-3")).await;
        t.converged().await;
        let mut seen = Vec::new();
        for query in [
            "",
            "tag=v1",
            "tag=v1&tag=none",
            "passing",
            "node-meta=rack:r1",
            "filter=Service.Port+%3D%3D+5001",
            "filter=%22v1%22+in+Service.Tags&passing",
            "filter=Service.ID+%3D%3D+%22web-2%22&pretty",
        ] {
            let plain = ok(&client, &with_query(WEB, query)).await;
            seen.push(plain.json().as_array().unwrap().len());
            for more in ["cached", "index=1", "cached&stale&index=1"] {
                let query = format!("{query}&{more}");
                let a = ok(&client, &with_query(WEB, query.trim_start_matches('&'))).await;
                assert_eq!(a.text(), plain.text(), "{query}");
                assert_eq!(backend(&a), ("streaming", "false"));
                assert_eq!((a.index(), contact(&a)), (plain.index(), 0), "{query}");
            }
        }
        assert_eq!(seen, [3, 1, 0, 2, 1, 1, 0, 1]);
        assert_eq!(streams(&t), 1);
    });
}

// req: CACHE-002, BQ-4 (agent.md §11.1)
#[test]
fn a_stream_has_no_empty_fields_and_its_config_only_doubles() {
    on_three("", async |t| {
        let [_, _, client] = caching(&t, "").await;
        // The numbers stay integers this way (http-api.md §9.22), as they do not in a body over HTTP.
        let numbers =
            json!({ "whole": 7, "negative": -7, "large": (1_u64 << 53) + 1, "list": [1] });
        let body = json!({ "Node": "ext-1", "Address": "192.0.2.9",
            "NodeMeta": {}, "TaggedAddresses": {},
            "Service": { "Service": "web", "Tags": [], "Meta": {}, "TaggedAddresses": {}, "Ports": [],
                "Weights": { "Passing": 1, "Warning": 0 },
                "Proxy": { "Config": numbers, "Upstreams": [{ "Config": numbers }],
                    "EnvoyExtensions": [{ "Arguments": numbers }] } } });
        register(&t.leader.server, body).await;
        t.converged().await;
        let plain = ok(&client, WEB).await;
        assert!(plain.text().contains("9007199254740993"));
        let differs = [
            (r#""Meta":{}"#, r#""Meta":null"#),
            (r#""TaggedAddresses":{}"#, r#""TaggedAddresses":null"#),
            (r#""Ports":[],"#, ""),
            ("9007199254740993", "9007199254740992"),
        ];
        let want = differs
            .iter()
            .fold(plain.text().to_owned(), |text, (server, view)| {
                assert!(text.contains(server), "{server}");
                text.replace(server, view)
            });
        let a = ok(&client, &format!("{WEB}?cached")).await;
        assert_eq!((a.text(), backend(&a).0), (&*want, "streaming"));
    });
}

// req: CACHE-002 (rulings M12-Q6, Q8)
#[test]
fn what_no_view_can_answer_opens_none() {
    on_three("", async |t| {
        let [_, _, client] = caching(&t, "").await;
        for query in [
            "",
            "consistent&index=1",
            "near=ext-1&cached",
            "near=ext-1&index=1",
        ] {
            let a = ok(&client, &with_query(WEB, query)).await;
            assert_eq!(backend(&a), ("blocking-query", "true"), "{query}");
        }
        let a = get(&client.app, &format!("{WEB}?cached&dc=other")).await;
        assert_eq!((a.status.as_u16(), cache(&a)), (500, (None, None)));
        let own = ok(&client, &format!("{WEB}?consistent&index=1")).await;
        assert_eq!(consistency(&own), "consistent");
        assert_eq!(streams(&t), 0);
    });
}

// req: API-005, CACHE-002 (http-api.md §9.5)
#[test]
fn a_streaming_read_names_a_bad_filter_alone() {
    on_three("", async |t| {
        let bare = "Selector \"Nope\" is not valid";
        for host in caching(&t, "").await {
            for query in ["cached", "index=1", "index=999999&wait=60s"] {
                let path = format!("{WEB}?filter=Nope%3D%3D1&{query}");
                let a = tokio::time::timeout(AT_ONCE, get(&host.app, &path))
                    .await
                    .unwrap();
                assert_eq!((a.status.as_u16(), a.text()), (500, bare), "{query}");
                assert_eq!(
                    (cache(&a), a.header("x-consul-index")),
                    ((None, None), None)
                );
            }
            let a = get(&host.app, &format!("{WEB}?filter=Nope%3D%3D1")).await;
            assert!(
                a.text().ends_with(&format!("evaluator: {bare}")),
                "{}",
                a.text()
            );
        }
        assert_eq!(streams(&t), 0);
    });
}

// req: CACHE-002 (rulings M12-Q14, Q16; rpc.md §9.21)
#[test]
fn a_view_that_calls_feed_says_so() {
    on_three("", async |t| {
        let [_, _, client] = caching(&t, "use_streaming_backend = false\n").await;
        for want in [MISS, NOW] {
            let a = ok(&client, &format!("{WEB}?cached")).await;
            assert_eq!((cache(&a), backend(&a)), (want, ("blocking-query", "true")));
        }
        let a = ok(&client, &format!("{WEB}?index=1")).await;
        assert_eq!(backend(&a), ("blocking-query", "true"));
        assert_eq!(streams(&t), 0);
        for i in t.cluster.all() {
            t.cluster.crash(i);
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        let a = ok(&client, &format!("{WEB}?cached")).await;
        assert_eq!(backend(&a), ("blocking-query", "false"));
        assert!(contact(&a) > 0);
    });
}

// req: CACHE-002 (rulings M12-Q10, Q18)
#[test]
fn a_view_without_a_server_says_its_age() {
    on_three("", async |t| {
        let [_, _, client] = caching(&t, "").await;
        let first = ok(&client, &format!("{WEB}?cached")).await;
        for i in t.cluster.all() {
            t.cluster.crash(i);
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        let a = ok(&client, &format!("{WEB}?cached")).await;
        assert_eq!((&a.body, a.header("x-cache")), (&first.body, Some("HIT")));
        let age: u64 = a.header("age").unwrap().parse().unwrap();
        assert!((3..=6).contains(&age), "{age}");
        // Who sees no age gets nothing old.
        for query in ["index=1", "", "consistent"] {
            let a = get(&client.app, &with_query(WEB, query)).await;
            assert_eq!(a.status, 500, "{query}: {}", a.text());
        }
        let a = controlled(&client, WEB, &["max-age=0"]).await;
        assert_eq!((a.status.as_u16(), cache(&a)), (500, (None, None)));
        let a = controlled(&client, WEB, &["max-age=0, stale-if-error=600"]).await;
        assert_eq!((a.status.as_u16(), &a.body), (200, &first.body));
    });
}

// req: API-006, CACHE-001 (rulings M12-Q2, Q3)
#[test]
fn control_is_read() {
    on_three("", async |t| {
        let [_, follower, client] = caching(&t, "").await;
        for host in [follower, client] {
            for path in [QUERY, DATACENTERS] {
                ok(&host, &format!("{path}?cached")).await;
                // cache.md §3
                for (lines, is_hit) in [
                    (&["max-age=60"][..], true),
                    (&["max-age=1"], false),
                    (&["Max-Age=60"], true),
                    (&["max-age=60, max-age=0"], false),
                    (&["max-age=0, max-age=60"], true),
                    (&["max-age=60", "max-age=0"], false),
                    (&["max-age=60, must-revalidate"], false),
                    (&["no-cache"], true),
                    (&["max-age=-1"], true),
                ] {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    let a = controlled(&host, path, lines).await;
                    let want = if is_hit {
                        (Some("HIT"), Some("2"))
                    } else {
                        MISS
                    };
                    assert_eq!((a.status.as_u16(), cache(&a)), (200, want), "{lines:?}");
                    controlled(&host, path, &["max-age=0"]).await;
                }
                let a = controlled(&host, path, &["max-age=1s"]).await;
                assert_eq!(a.status, 400);
            }
            // What follows is not older for it.
            ok(&host, &format!("{SERVICES}?cached")).await;
            let a = controlled(&host, SERVICES, &["max-age=0"]).await;
            assert_eq!(cache(&a), NOW);
        }
    });
}

// req: API-006, CACHE-001 (ruling M12-Q2)
#[test]
fn without_a_server_the_control_decides() {
    on_three("", async |t| {
        let [_, _, client] = caching(&t, "").await;
        for path in [SERVICES, QUERY] {
            ok(&client, &format!("{path}?cached")).await;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        for i in t.cluster.all() {
            t.cluster.crash(i);
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        let [services, query] = [SERVICES, QUERY].map(|path| format!("{path}?cached"));
        let (services, query) = (ok(&client, &services).await, ok(&client, &query).await);
        for (path, old) in [(SERVICES, services), (QUERY, query)] {
            let age = |a: &Answer| {
                assert_eq!(a.header("x-cache"), Some("HIT"), "{path}");
                a.header("age").unwrap().parse::<u64>().unwrap()
            };
            assert!((4..=6).contains(&age(&old)), "{path}: {}", age(&old));
            // No word of an old answer without an error.
            for control in [
                "max-age=0",
                "max-age=1",
                "must-revalidate",
                "max-age=0, stale-if-error=1",
            ] {
                let a = controlled(&client, path, &[control]).await;
                assert_eq!(
                    (a.status.as_u16(), cache(&a)),
                    (500, (None, None)),
                    "{control}"
                );
            }
            let a = controlled(&client, path, &["max-age=0, stale-if-error=600"]).await;
            assert_eq!((a.status.as_u16(), &a.body), (200, &old.body));
            assert!(age(&a) > age(&old));
        }
        let a = get(&client.app, &format!("{WEB_OF_CATALOG}?cached")).await;
        assert_eq!((a.status.as_u16(), cache(&a)), (500, (None, None)));
    });
}

// req: API-006, CACHE-001 (ruling M12-Q6)
#[test]
fn near_is_sorted() {
    on_three("", async |t| {
        let hosts = caching(&t, "").await;
        register(&t.leader.server, web("ext-2")).await;
        let at = |x| CoordinateCoordinate {
            vec: Some(vec![x, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]),
            ..CoordinateCoordinate::default()
        };
        let all = t.cluster.all();
        let set = coordinate_batch(&[("ext-1", at(0.0)), ("ext-2", at(1.0))]);
        t.cluster.propose(&all, set).await.unwrap();
        t.converged().await;
        for host in &hosts {
            for path in [WEB_OF_CATALOG, WEB, QUERY] {
                for want in [MISS, NOW] {
                    for (near, order) in
                        [("ext-1", ["ext-1", "ext-2"]), ("ext-2", ["ext-2", "ext-1"])]
                    {
                        let a = ok(host, &format!("{path}?cached&near={near}")).await;
                        let body = a.json();
                        let list = if path == QUERY { &body["Nodes"] } else { &body };
                        let of = |entry: &Value| {
                            let node = entry["Node"].as_str().or(entry["Node"]["Node"].as_str());
                            node.unwrap().to_owned()
                        };
                        let got: Vec<_> = list.as_array().unwrap().iter().map(of).collect();
                        assert_eq!(
                            (&got[..], cache(&a)),
                            (&order.map(String::from)[..], want),
                            "{path} {near}"
                        );
                    }
                }
            }
        }
    });
}

// req: API-006, CACHE-001 (ruling M12-Q16)
#[test]
fn use_cache_false() {
    let hcl = "http_config { use_cache = false }\ndiscovery_max_stale = \"10s\"\n";
    on_three(hcl, async move |t| {
        for host in caching(&t, hcl).await {
            // http-api.md §9.12
            for path in [DATACENTERS, SERVICES, WEB_OF_CATALOG, WEB, QUERY] {
                for _ in 0..2 {
                    let a = ok(&host, &format!("{path}?cached")).await;
                    assert_eq!(cache(&a), (None, None), "{path}");
                }
            }
            let a = ok(&host, &format!("{WEB}?cached")).await;
            assert_eq!(backend(&a), ("blocking-query", "true"));
            assert_eq!(consistency(&a), "stale");
            let a = ok(&host, &format!("{WEB}?index=1")).await;
            assert_eq!(backend(&a), ("streaming", "false"));
        }
    });
}

// req: API-006, CACHE-001 (ruling M12-Q15)
#[test]
fn a_server_answers_from_its_own_state() {
    on_three("", async |t| {
        let [_, follower, _] = caching(&t, "").await;
        let path = format!("{SERVICES}?cached");
        assert_eq!(cache(&ok(&follower, &path).await), MISS);
        let [leader, me, third] = t.numbers;
        isolate(me, &[leader, third]);
        turmoil::partition("test", host(leader));
        turmoil::partition("test", host(third));
        tokio::time::sleep(Duration::from_secs(5)).await;
        let a = ok(&follower, &path).await;
        let age: u64 = a.header("age").unwrap().parse().unwrap();
        assert_eq!(a.header("x-cache"), Some("HIT"));
        assert!((4..=5).contains(&age), "{age}");
        assert!(a.text().contains("web"));
        let a = controlled(&follower, SERVICES, &["max-age=0"]).await;
        assert_eq!((a.status.as_u16(), a.text()), (500, "No cluster leader"));
        let a = controlled(&follower, SERVICES, &["max-age=0, stale-if-error=60"]).await;
        assert_eq!(
            (a.status, a.header("x-cache")),
            (200.try_into().unwrap(), Some("HIT"))
        );
    });
}

// req: API-006, CACHE-001 (ruling M12-Q15)
#[test]
fn a_server_that_never_had_a_leader_answers_as_without_cached() {
    on_restarted("", async |host| {
        no_leader(&host).await;
        for _ in 0..2 {
            for (query, want) in [("cached", 500), ("cached&stale", 200)] {
                let a = get(&host.app, &format!("{SERVICES}?{query}")).await;
                let seen = if want == 200 { MISS } else { (None, None) };
                assert_eq!((a.status.as_u16(), cache(&a)), (want, seen), "{query}");
            }
        }
    });
}
