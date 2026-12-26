//! The prepared query routes (http-api.md §7.2, §9.6, §9.10, §9.14, §9.18, §9.24).
#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only crate

mod common;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderValue, header};
use common::support::{coordinate_batch, wait_until};
use common::{
    Answer, Host, assert_step, blocked, cut, get, on_host, on_server, on_three, put, recorded,
    register, request, send, send_body, with_body,
};
use serde_json::{Value, json};
use unsu_structs::CoordinateCoordinate;

const QUERY: &str = "/v1/query";
const UNKNOWN: &str = "00000000-0000-4000-8000-0000000000ff";
/// http-api.md §7.2.
const NO_ID: &str = "failed prepared query lookup: index error: UUID must be 36 characters";
const NO_ID_IN_A_WRITE: &str = "Prepared Query lookup failed: failed prepared query lookup: \
                                index error: UUID must be 36 characters";
const UNBOUND: &str = "Invalid prepared query: Must be bound to a session";
/// The headers of a read (http-api.md §9.6).
const HEADERS: [&str; 4] = [
    "x-consul-index",
    "x-consul-knownleader",
    "x-consul-lastcontact",
    "x-consul-query-backend",
];

fn outcome(a: &Answer) -> (u16, String) {
    (a.status.as_u16(), a.text().to_owned())
}

fn refused(status: u16, text: impl Into<String>) -> (u16, String) {
    (status, text.into())
}

/// What an update and a delete answer.
fn done() -> (u16, String) {
    (200, String::new())
}

async fn write(app: &Router, method: &str, path: &str, body: impl Into<Body>) -> (u16, String) {
    outcome(&send_body(app, method, path, body).await)
}

fn id(created: &Answer) -> String {
    assert_eq!(created.status, 200, "{}", created.text());
    created.json()["ID"].as_str().unwrap().to_owned()
}

/// Creates a query; gives its ID.
async fn create(app: &Router, body: &Value) -> String {
    id(&send_body(app, "POST", QUERY, body.to_string()).await)
}

/// A query `name` for the service `web`.
fn web(name: &str) -> Value {
    json!({ "Name": name, "Service": { "Service": "web" } })
}

/// The names of all queries, sorted.
async fn names(app: &Router) -> Vec<String> {
    let queries = get(app, QUERY).await.json();
    let names = queries.as_array().unwrap().iter();
    let mut names: Vec<_> = names
        .map(|q| q["Name"].as_str().unwrap().to_owned())
        .collect();
    names.sort();
    names
}

async fn with_coordinates(host: &Host, coordinates: &[(&str, f64)]) {
    let coordinates = coordinates.iter().map(|(node, x)| {
        let mut vec = vec![0.0; 8];
        vec[0] = *x;
        let coordinate = CoordinateCoordinate {
            vec: Some(vec),
            error: 1.5,
            height: 0.0001,
            ..CoordinateCoordinate::default()
        };
        (*node, coordinate)
    });
    let entry = coordinate_batch(&coordinates.collect::<Vec<_>>());
    host.server.propose(entry).await.unwrap();
}

/// `web` on `ext-1`, `ext-2` and `ext-3`, whose places are 1, 0 and 10, as in the recording; this
/// server's node is at -1.
async fn with_web(host: &Host) {
    for n in 1..=3 {
        let body = json!({ "Node": format!("ext-{n}"), "Address": format!("192.0.2.5{n}"),
            "Service": { "Service": "web" } });
        register(&host.server, body).await;
    }
    let own = json!({ "Node": "node-1", "Address": "192.0.2.1" });
    register(&host.server, own).await;
    let places = [
        ("ext-1", 1.0),
        ("ext-2", 0.0),
        ("ext-3", 10.0),
        ("node-1", -1.0),
    ];
    with_coordinates(host, &places).await;
}

/// The nodes of an execution, in its order.
fn nodes(a: &Answer) -> Vec<String> {
    assert_eq!(a.status, 200, "{}", a.text());
    let json = a.json();
    let nodes = json["Nodes"].as_array().unwrap().iter();
    nodes
        .map(|n| n["Node"]["Node"].as_str().unwrap().to_owned())
        .collect()
}

// req: API-001, API-002, API-003, API-004, API-006, PQ-001
#[test]
fn queries_answer_as_recorded() {
    on_host("", async |host| {
        let own = json!({ "Node": "node-1", "Address": "192.0.2.1",
            "Check": { "CheckID": "serfHealth", "Name": "serfHealth", "Status": "passing" } });
        register(&host.server, own).await;
        let mut ids: Vec<(&str, String)> = Vec::new();
        // All steps but those that write the coordinates and wait for them.
        for name in [
            "register-ext1",
            "register-ext2",
            "register-ext3",
            "list-empty",
            "create-q1",
            "list-one",
            "get-q1",
            "get-by-name",
            "get-unknown-id",
            "update-q1",
            "get-q1-updated",
            "update-q1-body-id",
            "get-q1-body-id",
            "update-unknown",
            "update-bad-id",
            "delete-q1",
            "delete-q1-again",
            "list-after-delete",
            "create-all",
            "execute-near-ext3",
            "execute-near-ext2",
            "execute-by-id-limit",
            "execute-limit-1",
            "execute-stale",
            "execute-cached",
            "execute-connect",
            "execute-bad-limit",
            "execute-dc-unknown",
            "execute-unknown",
            "execute-put",
            "explain-all",
            "explain-unknown",
            "create-passing",
            "execute-passing",
            "create-ignore-check",
            "execute-ignore-check",
            "create-tags",
            "execute-tags",
            "create-meta",
            "execute-meta",
            "create-dns-ttl",
            "execute-dns-ttl",
            "create-failover",
            "execute-failover",
            "create-template-geo",
            "execute-template-geo",
            "explain-template-geo",
            "explain-template-prefix",
            "explain-template-nomatch",
            "create-template-vars",
            "explain-template-vars",
            "explain-template-vars-empty",
            "create-static-over-template",
            "explain-static-over-template",
            "create-template-catch-all",
            "execute-catch-all",
            "create-template-catch-all-again",
            "session",
            "create-bound",
            "get-bound",
            "destroy-session",
            "get-bound-gone",
            "create-duplicate-name",
            "create-empty",
            "create-no-service-name",
            "create-bad-template-type",
            "create-bad-regexp",
            "create-unknown-session",
            "create-negative-nearest",
            "create-bad-json",
            "create-dc-unknown",
            "list-put",
            "list-delete",
        ] {
            let mut step = recorded("query", name);
            for (name, id) in &ids {
                step = step.with(name, id);
            }
            let a = send(&host.app, step.request()).await;
            assert_step(&step, a.status, &a.headers, &a.body);
            match name {
                "register-ext3" => {
                    let places = [("ext-1", 1.0), ("ext-2", 0.0), ("ext-3", 10.0)];
                    with_coordinates(&host, &places).await;
                }
                "create-q1" => ids.push(("q1", id(&a))),
                "create-all" => ids.push(("all", id(&a))),
                "session" => ids.push(("s1", id(&a))),
                "create-bound" => ids.push(("bound", id(&a))),
                _ => {}
            }
        }
    });
}

// req: API-001, API-003, PQ-001
#[test]
fn updates() {
    on_host("", async |host| {
        let app = &host.app;
        let own = create(app, &web("q")).await;
        let path = format!("{QUERY}/{own}");
        let q = web("changed").to_string();
        let unknown = format!("{QUERY}/{UNKNOWN}");
        // http-api.md §7.2, §9.14
        for (path, body, want) in [
            (&*path, "", refused(500, UNBOUND)),
            (&path, "null", refused(500, UNBOUND)),
            (&path, " \n", refused(400, "Request decode failed: EOF")),
            ("/v1/query/q", &q, refused(500, NO_ID_IN_A_WRITE)),
            (
                &unknown,
                &q,
                refused(
                    500,
                    format!("Cannot modify non-existent prepared query: '{UNKNOWN}'"),
                ),
            ),
            (
                &path,
                r#"{"Name":"q","Service":{"Service":"s"},"DNS":{"TTL":"abc"}}"#,
                refused(
                    500,
                    r#"Invalid prepared query: Bad DNS TTL 'abc': time: invalid duration "abc""#,
                ),
            ),
            (
                &path,
                r#"{"Name":"q","Service":{"Service":"s"},"DNS":{"TTL":"-1s"}}"#,
                refused(
                    500,
                    "Invalid prepared query: DNS TTL '-1000000000', must be >=0",
                ),
            ),
        ] {
            assert_eq!(
                write(app, "PUT", path, body.to_owned()).await,
                want,
                "PUT {path} {body}"
            );
        }
        assert_eq!(names(app).await, ["q"]);
        let body =
            format!(r#"{{"ID":"{UNKNOWN}","name":"changed","Service":{{"Service":"web"}}}}"#);
        let a = send_body(app, "PUT", &path, body).await;
        assert_eq!(outcome(&a), done());
        assert_eq!(
            a.header("content-type"),
            Some("application/json; charset=utf-8")
        );
        let got = get(app, &path).await.json();
        assert_eq!(
            (&got[0]["ID"], &got[0]["Name"]),
            (&json!(own), &json!("changed"))
        );
        assert_eq!(names(app).await, ["changed"]);
    });
}

// req: API-001, API-003, API-008, ARC-6, PQ-001
#[test]
fn query_bodies() {
    const MAX: usize = 524_288;
    on_host("", async |host| {
        let app = &host.app;
        let path = format!("{QUERY}/{}", create(app, &web("q")).await);
        let body = web("n").to_string();
        for (method, path) in [("POST", QUERY), ("PUT", &*path)] {
            // What a reply holds goes a little after it.
            wait_until("no write", || host.server.client_writes() == 0)
                .await
                .unwrap();
            let index = || host.server.metrics().borrow().last_log_index;
            let before = index();
            let more = format!(r#"{},"Datacenter":"unsu-ref"}}"#, &body[..body.len() - 1]);
            for (path, body, want) in [
                // http-api.md §9.14
                (
                    path,
                    Body::from(more),
                    refused(
                        400,
                        "Request decode failed: json: unknown field \"Datacenter\"",
                    ),
                ),
                (
                    &format!("{path}?dc=nope"),
                    body.clone().into(),
                    refused(500, "No path to datacenter"),
                ),
                // ruling: M5-Q46
                (path, "null".into(), refused(500, UNBOUND)),
                // http-api.md §9.23; ruling: M5-Q48
                (
                    path,
                    cut(body.clone()),
                    refused(400, "Request decode failed: unexpected EOF"),
                ),
            ] {
                assert_eq!(
                    write(app, method, path, body).await,
                    want,
                    "{method} {want:?}"
                );
            }
            let padded = |len: usize| format!("{body}{}", " ".repeat(len - body.len()));
            let a = send_body(app, method, path, padded(MAX + 1)).await;
            let text = "Request body too large, max size: 524288 bytes";
            assert_eq!(outcome(&a), refused(413, text), "{method}");
            assert_eq!(a.header("connection"), Some("close"), "{method}");
            assert_eq!(a.header("x-consul-default-acl-policy"), None, "{method}");
            assert_eq!(index(), before, "{method}");
            let a = send_body(app, method, path, padded(MAX)).await;
            assert_eq!(a.status, 200, "{method}: {}", a.text());
            // The next one has the name for itself.
            let gone = write(app, "PUT", path, web("other").to_string()).await;
            assert_eq!(gone.0, if method == "PUT" { 200 } else { 405 });
            for q in get(app, QUERY).await.json().as_array().unwrap() {
                if q["Name"] == "n" {
                    let path = format!("{QUERY}/{}", q["ID"].as_str().unwrap());
                    assert_eq!(write(app, "DELETE", &path, "").await, done());
                }
            }
        }
        // A create alone: http-api.md §9.14.
        let given = json!({ "ID": UNKNOWN, "Name": "n", "Service": { "Service": "s" } });
        for (body, want) in [
            ("", refused(400, "Request decode failed: EOF")),
            (
                &given.to_string(),
                refused(500, "ID must be empty when creating a new prepared query"),
            ),
            // ruling: M5-Q62
            (
                r#"{"Name":"n","Service":{"Service":"s"},"service":{"Near":"x"}}"#,
                refused(
                    400,
                    "Request decode failed: the key \"Service\" comes twice",
                ),
            ),
        ] {
            assert_eq!(
                write(app, "POST", QUERY, body.to_owned()).await,
                want,
                "{body}"
            );
        }
        assert_eq!(names(app).await, ["other"]);
        // http-api.md §9.14: of two texts the last counts.
        let twice = r#"{"Name":"x","name":"y","Service":{"Service":"s"}}"#;
        assert_eq!(write(app, "POST", QUERY, twice).await.0, 200);
        assert_eq!(names(app).await, ["other", "y"]);
    });
}

// req: API-001, API-004, PQ-001
#[test]
fn query_writes_look_at_no_parameter_of_a_read() {
    on_host("", async |host| {
        let app = &host.app;
        // http-api.md §9.18; with `None` the header `Cache-Control`.
        for query in [
            Some("index=abc"),
            Some("wait=abc"),
            Some("stale&consistent"),
            Some("max_stale=abc"),
            Some("ns=x"),
            Some("ns=default"),
            Some("partition=x"),
            None,
        ] {
            let ask = async |method: &str, path: &str, body: String| {
                let path = query.map_or(path.to_owned(), |query| format!("{path}?{query}"));
                let mut r = with_body(request(method, &path), body);
                if query.is_none() {
                    let value = HeaderValue::from_static("max-age=abc");
                    r.headers_mut().insert(header::CACHE_CONTROL, value);
                }
                send(app, r).await
            };
            let path = id(&ask("POST", QUERY, web("a").to_string()).await);
            let path = format!("{QUERY}/{path}");
            assert_eq!(names(app).await, ["a"], "{query:?}");
            let a = ask("PUT", &path, web("b").to_string()).await;
            assert_eq!(outcome(&a), done(), "{query:?}");
            assert_eq!(names(app).await, ["b"], "{query:?}");
            let a = ask("DELETE", &path, String::new()).await;
            assert_eq!(outcome(&a), done(), "{query:?}");
            assert!(names(app).await.is_empty(), "{query:?}");
        }
    });
}

// req: API-001, API-004, PQ-001
#[test]
fn query_reads_ignore_ns_partition_and_filter() {
    on_host("", async |host| {
        let app = &host.app;
        let id = create(app, &web("q")).await;
        // `fixtures/api/server-agent/logs/w20-1.txt`, `f3-headers-2.txt`
        for path in [
            QUERY.to_owned(),
            format!("{QUERY}/{id}"),
            format!("{QUERY}/{id}/execute"),
            format!("{QUERY}/{id}/explain"),
            format!("{QUERY}/q/execute"),
        ] {
            let usual = outcome(&get(app, &path).await);
            assert_eq!(usual.0, 200, "{path}");
            for query in [
                "ns=x",
                "ns=default",
                "partition=x",
                "ns=x&partition=x",
                "filter=(",
            ] {
                let a = get(app, &format!("{path}?{query}")).await;
                assert_eq!(outcome(&a), usual, "{path}?{query}");
            }
            let a = get(app, &format!("{path}?index=abc")).await;
            assert_eq!(outcome(&a), refused(400, "Invalid index"), "{path}");
        }
    });
}

// req: API-001, API-004, PQ-001, CAT-003
#[test]
fn execute_parameters() {
    on_host("", async |host| {
        with_web(&host).await;
        let app = &host.app;
        create(app, &web("q")).await;
        let connect = json!({ "Name": "qc", "Service": { "Service": "web", "Connect": true } });
        create(app, &connect).await;
        let execute = async |query: &str| get(app, &format!("{QUERY}/q/execute?{query}")).await;

        // http-api.md §7.2, §9.24
        let by_distance = ["ext-3", "ext-1", "ext-2"];
        for (limit, n) in [
            ("1", 1),
            ("%2B1", 1),
            ("2", 2),
            ("", 3),
            ("0", 3),
            ("-1", 3),
            ("9223372036854775807", 3),
        ] {
            let a = execute(&format!("near=ext-3&limit={limit}")).await;
            assert_eq!(nodes(&a), by_distance[..n], "{limit}");
        }
        for (sent, shown, reason) in [
            ("abc", "abc", "invalid syntax"),
            ("1.5", "1.5", "invalid syntax"),
            ("%22", "\\\"", "invalid syntax"),
            (
                "99999999999999999999",
                "99999999999999999999",
                "value out of range",
            ),
            (
                "-9223372036854775809",
                "-9223372036854775809",
                "value out of range",
            ),
        ] {
            let a = execute(&format!("limit={sent}")).await;
            let text = format!("Bad limit: strconv.Atoi: parsing \"{shown}\": {reason}");
            assert_eq!(outcome(&a), refused(500, text));
            assert_eq!(HEADERS.map(|h| a.header(h)), [None; 4], "{sent}");
        }

        for query in ["connect", "connect=", "connect=false", "connect=0"] {
            assert_eq!(nodes(&execute(query).await).len(), 3, "{query}");
            let stored = get(app, &format!("{QUERY}/qc/execute?{query}")).await;
            assert!(nodes(&stored).is_empty(), "{query}");
        }
        for query in ["connect=true", "connect=1"] {
            assert!(nodes(&execute(query).await).is_empty(), "{query}");
        }
        let a = execute("connect=x").await;
        let text =
            "Error parsing 'connect' value: strconv.ParseBool: parsing \"x\": invalid syntax";
        assert_eq!(outcome(&a), refused(500, text));
        assert_eq!(HEADERS.map(|h| a.header(h)), [None; 4]);

        assert_eq!(
            nodes(&execute("near=_agent").await),
            ["ext-2", "ext-1", "ext-3"]
        );
        let mut all = nodes(&execute("near=none").await);
        all.sort();
        assert_eq!(all, ["ext-1", "ext-2", "ext-3"]);
        // The stored `_agent` is this node as well.
        let near = json!({ "Name": "qn", "Service": { "Service": "web", "Near": "_agent" } });
        let id = create(app, &near).await;
        let a = get(app, &format!("{QUERY}/qn/execute")).await;
        // Unsorted ones are shuffled, so one answer could be right by chance.
        for _ in 0..10 {
            let a = get(app, &format!("{QUERY}/qn/execute")).await;
            assert_eq!(nodes(&a), ["ext-2", "ext-1", "ext-3"]);
        }

        // http-api.md §9.4: absent tags, and checks (§7.2).
        let first = &a.json()["Nodes"][0];
        assert_eq!(
            (&first["Service"]["Tags"], &first["Checks"]),
            (&json!([]), &Value::Null)
        );

        // http-api.md §9.5
        for (path, cache) in [
            (format!("{QUERY}/q/execute"), Some("MISS")),
            (format!("{QUERY}/q/explain"), None),
            (format!("{QUERY}/{id}"), None),
            (QUERY.to_owned(), None),
        ] {
            let a = get(app, &format!("{path}?cached")).await;
            assert_eq!((a.status.as_u16(), a.header("x-cache")), (200, cache));
            assert_eq!(get(app, &path).await.header("x-cache"), None, "{path}");
        }
        let a = get(app, &format!("{QUERY}/none/execute?cached")).await;
        assert_eq!((a.status.as_u16(), a.header("x-cache")), (404, None));
    });
}

// req: API-004, API-006, PQ-001
#[test]
fn execute_says_index_1() {
    on_host("", async |host| {
        with_web(&host).await;
        create(&host.app, &web("q")).await;
        put(&host.server, "a", 0, b"v").await;
        for action in ["execute", "explain"] {
            for (query, level) in [
                ("", "leader"),
                ("?stale", "stale"),
                ("?consistent", "consistent"),
                ("?index=1&wait=1m", "leader"),
            ] {
                let a = get(&host.app, &format!("{QUERY}/q/{action}{query}")).await;
                // http-api.md §7.2, §3.2
                let body = a.json();
                assert_eq!((a.index(), &body["Index"]), (1, &json!(1)), "{query}");
                assert_eq!(body["ConsistencyLevel"], level, "{query}");
                let header = a.header("x-consul-effective-consistency");
                assert_eq!(header, Some(level), "{query}");
            }
        }
    });
}

// req: API-001, API-003, API-004, PQ-001
#[test]
fn query_paths_and_methods() {
    on_host("", async |host| {
        with_web(&host).await;
        let app = &host.app;
        let id = create(app, &web("q")).await;
        let read = [Some("1"), Some("false"), Some("0"), Some("blocking-query")];
        // http-api.md §9.24, in the order of its tables.
        for (path, status, text) in [
            ("/v1/query/", 500, NO_ID),
            ("/v1/query/a/b", 500, NO_ID),
            (&format!("/v1/query/{id}/"), 500, NO_ID),
            (&format!("/v1/query/{id}/execute/"), 500, NO_ID),
            ("/v1/query/a/b/execute", 404, "Query not found"),
            ("/v1/query/a/b/explain", 404, "Query not found"),
            ("/v1/query/execute", 404, "Query not found"),
            ("/v1/query/explain", 404, "Query not found"),
        ] {
            let a = get(app, path).await;
            assert_eq!(outcome(&a), refused(status, text), "{path}");
            assert_eq!(HEADERS.map(|h| a.header(h)), read, "{path}");
            assert_eq!(a.header("x-consul-effective-consistency"), None, "{path}");
        }
        for method in ["PUT", "DELETE"] {
            let a = send_body(app, method, "/v1/query/", web("n").to_string()).await;
            assert_eq!(outcome(&a), refused(500, NO_ID_IN_A_WRITE), "{method}");
            assert_eq!(HEADERS.map(|h| a.header(h)), [None; 4], "{method}");
        }
        let a = get(app, &format!("/v1/query/{id}%2Fexecute")).await;
        assert_eq!(nodes(&a).len(), 3);
        // ruling: M5-Q16
        let a = get(app, "/v1/query/%ff/execute").await;
        assert_eq!(outcome(&a), refused(400, "The path must be valid UTF-8"));

        let [one, execute, explain] =
            ["", "/execute", "/explain"].map(|end| format!("/v1/query/{id}{end}"));
        for (path, options, body, allow, wrong) in [
            (
                QUERY,
                "OPTIONS,GET,POST",
                "",
                "OPTIONS,GET,POST",
                &["PUT", "DELETE", "PATCH"][..],
            ),
            (
                "/v1/query/",
                "OPTIONS,GET,PUT,DELETE",
                "{}",
                "GET,PUT,DELETE",
                &["POST", "PATCH"],
            ),
            (
                &one,
                "OPTIONS,GET,PUT,DELETE",
                "{}",
                "GET,PUT,DELETE",
                &["POST"],
            ),
            (
                &execute,
                "OPTIONS,GET",
                "{}",
                "GET",
                &["PUT", "POST", "DELETE"],
            ),
            (
                &explain,
                "OPTIONS,GET",
                "{}",
                "GET",
                &["PUT", "POST", "DELETE"],
            ),
        ] {
            let a = send(app, request("OPTIONS", path)).await;
            assert_eq!(outcome(&a), (200, body.to_owned()), "{path}");
            assert_eq!(a.header("allow"), Some(options), "{path}");
            for method in wrong {
                let a = send_body(app, method, path, web("n").to_string()).await;
                assert_eq!(a.status, 405, "{method} {path}");
                assert_eq!(a.text(), format!("method {method} not allowed"));
                assert_eq!(a.header("allow"), Some(allow), "{method} {path}");
            }
        }
        assert_eq!(names(app).await, ["q"]);
    });
}

// req: API-001, PQ-001
#[test]
fn the_exact_name_comes_before_a_template() {
    on_server("", async |app| {
        let template = json!({ "Name": "geo", "Template": { "Type": "name_prefix_match" },
            "Service": { "Service": "template${name.suffix}" } });
        create(&app, &template).await;
        let exact = json!({ "Name": "geo-x", "Service": { "Service": "exact" } });
        create(&app, &exact).await;
        // http-api.md §7.2
        for (name, query, service) in [("geo-x", "geo-x", "exact"), ("geo-y", "geo", "template-y")]
        {
            let a = get(&app, &format!("{QUERY}/{name}/execute")).await;
            assert_eq!(a.json()["Service"], service);
            let explained = get(&app, &format!("{QUERY}/{name}/explain")).await.json();
            let explained = &explained["Query"];
            assert_eq!(
                (&explained["Name"], &explained["Service"]["Service"]),
                (&json!(query), &json!(service))
            );
        }
    });
}

// req: API-006, PQ-001
#[test]
fn discovery_max_stale_leaves_queries_alone() {
    on_host("discovery_max_stale = \"10s\"\n", async |host| {
        let id = create(&host.app, &web("q")).await;
        // http-api.md §9.10; the first shows that the key is on.
        for (path, level) in [
            ("/v1/catalog/nodes", "stale"),
            (QUERY, "leader"),
            (&format!("{QUERY}/{id}"), "leader"),
            (&format!("{QUERY}/q/execute"), "leader"),
            (&format!("{QUERY}/q/explain"), "leader"),
            (&format!("{QUERY}?stale"), "stale"),
        ] {
            let a = get(&host.app, path).await;
            assert_eq!(
                (
                    a.status.as_u16(),
                    a.header("x-consul-effective-consistency")
                ),
                (200, Some(level)),
                "{path}"
            );
        }
    });
}

// req: API-004, BQ-1, PQ-001
#[test]
fn a_list_wakes_on_a_query() {
    on_host("", async |host| {
        let path = format!("{QUERY}/{}", create(&host.app, &web("a")).await);
        for read in [QUERY, &path] {
            let name = format!("for {read}");
            let index = get(&host.app, read).await.index();
            let read = format!("{read}?index={index}&wait=30s");
            let read = blocked(&host.app, &read, &host.server).await;
            // http-api.md §3.4.2: another table.
            put(&host.server, "k", 0, name.as_bytes()).await;
            assert!(!read.is_finished());
            let body = web(&name).to_string();
            assert_eq!(write(&host.app, "PUT", &path, body).await, done());
            let a = read.await.unwrap();
            assert!(a.index() > index);
            assert_eq!(a.json()[0]["Name"], name);
        }
    });
}

// req: API-003, API-004, API-006, PQ-001
#[test]
fn a_follower_answers_as_the_leader() {
    on_three("", async |t| {
        with_web(&t.leader).await;
        let id = create(&t.follower.app, &web("q")).await;
        t.converged().await;
        let one = format!("{QUERY}/{id}");
        let bad = r#"{"Name":"n","Session":"none","Service":{"Service":"s"}}"#;
        // http-api.md §9.6; `fixtures/api/server-agent/logs/f3-1.txt`
        for (host, prefix) in [(&t.leader, ""), (&t.follower, "rpc error making call: ")] {
            let app = &host.app;
            for (path, status, text) in [
                ("nope", 500, NO_ID),
                (UNKNOWN, 404, "Query not found"),
                ("nope/execute", 404, "Query not found"),
                ("nope/explain", 404, "Query not found"),
            ] {
                let a = get(app, &format!("{QUERY}/{path}")).await;
                assert_eq!(outcome(&a), refused(status, format!("{prefix}{text}")));
                assert_eq!(a.index(), 1, "{path}");
                let a = get(app, &format!("{QUERY}/{path}?dc=nope")).await;
                assert_eq!(outcome(&a), refused(500, "No path to datacenter"));
                assert_eq!(a.index(), 1, "{path}");
            }
            let a = get(app, &format!("{QUERY}/nope/execute?stale")).await;
            assert_eq!(outcome(&a), refused(404, "Query not found"));
            for (method, path, body, text) in [
                (
                    "POST",
                    QUERY,
                    bad,
                    "raft apply failed: invalid session \"none\"",
                ),
                ("PUT", "/v1/query/nope", bad, NO_ID_IN_A_WRITE),
                ("DELETE", "/v1/query/nope", "", NO_ID_IN_A_WRITE),
            ] {
                let want = refused(500, format!("{prefix}{text}"));
                assert_eq!(write(app, method, path, body).await, want, "{path}");
            }
            // http-api.md §9.10
            for path in [
                QUERY,
                &one,
                &format!("{one}/execute"),
                &format!("{one}/explain"),
            ] {
                let is_action = path.ends_with('e') || path.ends_with("explain");
                for (query, level) in [
                    ("max_stale=10s", "stale"),
                    ("stale&max_stale=1ns", "leader"),
                ] {
                    let level = if prefix.is_empty() { "stale" } else { level };
                    let a = get(app, &format!("{path}?{query}")).await;
                    let header = a.header("x-consul-effective-consistency");
                    assert_eq!((a.status.as_u16(), header), (200, Some(level)), "{path}");
                    if is_action && path != one {
                        assert_eq!(a.json()["ConsistencyLevel"], level, "{path}");
                    }
                }
            }
        }
        assert_eq!(write(&t.follower.app, "DELETE", &one, "").await, done());
        assert_eq!(names(&t.leader.app).await, [""; 0]);
    });
}
