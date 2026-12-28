//! The catalog routes (http-api.md §4.3, §7.7, §9.4, §9.14, §9.18 to §9.22), and what their writes
//! have in common with `/v1/coordinate/update`.
#![allow(clippy::unwrap_used, clippy::panic)] // test-only crate

mod common;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderValue, header};
use common::{
    Answer, Host, call, cut, get, on_host, on_server, on_three, recorded, register,
    register_recorded, request, send, send_body, support, with_body,
};
use regex::Regex;
use serde::de::IgnoredAny;
use serde_json::{Value, json};
use unsu_server::REQUEST_TOO_LARGE;
use unsu_structs::go::Opaque;
use unsu_structs::{NodeService, RegisterRequest, TxnOp, TxnRequest, TxnServiceOp};

const REGISTER: &str = "/v1/catalog/register";
const DEREGISTER: &str = "/v1/catalog/deregister";
const UPDATE: &str = "/v1/coordinate/update";

/// Sends `body` to `path`; gives the status and the text of the answer.
async fn write(app: &Router, path: &str, body: impl Into<Body>) -> (u16, String) {
    outcome(&send_body(app, "PUT", path, body).await)
}

fn outcome(a: &Answer) -> (u16, String) {
    (a.status.as_u16(), a.text().to_owned())
}

/// The answer to a write of the catalog that was carried out.
fn done() -> (u16, String) {
    (200, "true".to_owned())
}

/// A good body for each write route: a new node `new`, the end of `old` and a coordinate of
/// `placed`, which [`with_nodes`] has registered.
fn writes() -> [(&'static str, Value); 3] {
    let coord = json!({ "Vec": [1, 0, 0, 0, 0, 0, 0, 0], "Error": 1.5 });
    [
        (REGISTER, json!({ "Node": "new", "Address": "192.0.2.1" })),
        (DEREGISTER, json!({ "Node": "old" })),
        (UPDATE, json!({ "Node": "placed", "Coord": coord })),
    ]
}

async fn with_nodes(host: &Host) {
    for node in ["old", "placed"] {
        register(
            &host.server,
            json!({ "Node": node, "Address": "192.0.2.1" }),
        )
        .await;
    }
}

/// Whether each body of [`writes`] was carried out, in their order.
async fn written(host: &Host) -> [bool; 3] {
    let node = async |name: &str| {
        let a = get(&host.app, &format!("/v1/catalog/node/{name}")).await;
        a.text() != "null"
    };
    let placed = get(&host.app, "/v1/coordinate/node/placed").await;
    [node("new").await, !node("old").await, placed.status == 200]
}

/// The three registrations of `catalog`.
async fn with_catalog(host: &Host) {
    let steps = [
        "register-ext1",
        "register-ext1-second-service",
        "register-ext2",
    ];
    register_recorded(&host.server, "catalog", &steps).await;
}

// req: API-001, API-002
#[test]
fn services_lists_names_and_tags() {
    on_host("", async |host| {
        let services = "/v1/catalog/services";
        // http-api.md §9.4: an empty list is no `null`.
        assert_eq!(get(&host.app, services).await.text(), "{}");
        with_catalog(&host).await;
        // As recorded, without the service `consul` of the reference's own servers.
        let want = json!({ "api": [], "web": ["v1", "primary", "v2"] });
        assert_eq!(get(&host.app, services).await.json(), want);
    });
}

// req: API-004
#[test]
fn index_headers_follow_the_rows() {
    on_host("", async |host| {
        let check = async || {
            let a = get(&host.app, "/v1/catalog/nodes").await;
            let nodes = a.json();
            let indexes = nodes.as_array().unwrap().iter();
            let highest = indexes.map(|n| n["ModifyIndex"].as_u64().unwrap()).max();
            assert_eq!(Some(a.index()), highest);
            a.index()
        };
        with_catalog(&host).await;
        let before = check().await;
        let body = json!({ "Node": "ext-3", "Address": "192.0.2.53" });
        register(&host.server, body).await;
        assert!(check().await > before);
    });
}

// req: API-002
#[test]
fn absent_fields_are_shown_as_recorded() {
    on_host("", async |host| {
        for path in ["/v1/catalog/nodes", "/v1/catalog/service/web"] {
            assert_eq!(get(&host.app, path).await.text(), "[]", "{path}");
        }
        let node = json!({ "Node": "bare", "Address": "192.0.2.1" });
        register(&host.server, node.clone()).await;
        let body = async |path: &str| get(&host.app, path).await.json();
        // http-api.md §9.4: a node without services.
        assert_eq!(body("/v1/catalog/node/bare").await["Services"], json!({}));
        let list = "/v1/catalog/node-services/bare";
        assert_eq!(body(list).await["Services"], Value::Null);
        let unknown = body("/v1/catalog/node-services/nope").await;
        assert_eq!(unknown, json!({ "Node": null, "Services": null }));

        let mut with_service = node;
        with_service["Service"] = json!({ "Service": "web" });
        register(&host.server, with_service.clone()).await;
        // `fixtures/api/recorded/index-tables.json`, step `service-health-service`.
        let health = body("/v1/health/service/web").await[0].clone();
        assert_eq!(health["Checks"], json!([]));

        with_service["Check"] = json!({ "CheckID": "c", "Name": "c", "ServiceID": "web" });
        register(&host.server, with_service).await;
        // http-api.md §9.4, the last table.
        let on_node = body("/v1/catalog/node/bare").await["Services"]["web"].clone();
        let in_list = body(list).await["Services"][0].clone();
        let health = body("/v1/health/service/web").await[0].clone();
        for service in [&on_node, &in_list, &health["Service"]] {
            assert_eq!(
                (&service["Tags"], &service["Meta"]),
                (&json!([]), &Value::Null)
            );
            assert_eq!(service["Weights"], json!({ "Passing": 1, "Warning": 1 }));
            let service = service.as_object().unwrap();
            assert!(!service.contains_key("TaggedAddresses") && !service.contains_key("Port"));
        }
        let service = body("/v1/catalog/service/web").await[0].clone();
        assert_eq!(service["ServiceTags"], json!([]));
        assert_eq!(service["ServiceMeta"], json!({}));
        assert_eq!(
            (&service["ServicePort"], &service["NodeMeta"]),
            (&json!(0), &Value::Null)
        );
        for path in ["node/bare", "checks/web", "state/any"] {
            let check = body(&format!("/v1/health/{path}")).await[0].clone();
            assert_eq!(check["ServiceTags"], json!([]), "{path}");
        }
        assert_eq!(health["Checks"][0]["ServiceTags"], json!([]));
        assert_eq!(health["Node"]["Meta"], Value::Null);
    });
}

// req: API-004
#[test]
fn every_tag_must_match() {
    on_host("", async |host| {
        with_catalog(&host).await;
        for route in ["/v1/catalog/service/web", "/v1/health/service/web"] {
            // http-api.md §9.10.
            for (query, want) in [
                ("tag=v1", 1),
                ("tag=v1&tag=primary", 1),
                ("tag=v1&tag=v2", 0),
                ("tag=", 0),
                ("tag=v1&tag=", 0),
                ("", 2),
            ] {
                let a = get(&host.app, &format!("{route}?{query}")).await;
                assert_eq!(a.json().as_array().unwrap().len(), want, "{route}?{query}");
            }
        }
    });
}

// req: API-003
#[test]
fn an_empty_parameter_is_400() {
    on_server("", async |app| {
        // http-api.md §9.3; the text for a state is unsu's.
        for (path, want) in [
            ("/v1/catalog/node/", "Missing node name"),
            ("/v1/catalog/node-services/", "Missing node name"),
            ("/v1/catalog/service/", "Missing service name"),
            ("/v1/health/node/", "Missing node name"),
            ("/v1/health/checks/", "Missing service name"),
            ("/v1/health/service/", "Missing service name"),
            ("/v1/health/state/", "Missing check state"),
        ] {
            let a = get(&app, path).await;
            assert_eq!((a.status.as_u16(), a.text()), (400, want), "{path}");
            assert_eq!(a.header("x-consul-index"), None, "{path}");
        }
        for path in [
            "/v1/catalog/node/%2E%2E",
            "/v1/catalog/node/a%2Fb",
            "/v1/catalog/node/a/b",
        ] {
            let a = get(&app, path).await;
            assert_eq!((a.status.as_u16(), a.text()), (200, "null"), "{path}");
        }
        assert_eq!(get(&app, "/v1/health/service/a/b").await.text(), "[]");
    });
}

// req: API-001, API-003
#[test]
fn datacenters_ignores_the_datacenter() {
    on_server("", async |app| {
        let datacenters =
            async |query: &str| get(&app, &format!("/v1/catalog/datacenters?{query}")).await;
        // http-api.md §9.5, §9.6.
        for query in ["dc=nope", "dc=unsu-ref", "filter=Nope==1"] {
            let a = datacenters(query).await;
            assert_eq!((a.status.as_u16(), a.text()), (200, "[\"unsu-ref\"]"));
        }
        // ruling: M5-Q37: Consul ignores these too.
        for query in ["index=abc", "ns=x"] {
            assert_eq!(datacenters(query).await.status, 400, "{query}");
        }
    });
}

// req: API-001, API-002, API-003, CAT-001
#[test]
fn writes_refuse_as_recorded() {
    on_host("", async |host| {
        for path in [REGISTER, DEREGISTER] {
            // http-api.md §3.5
            let a = get(&host.app, path).await;
            assert_eq!(a.status, 405, "{path}");
            assert_eq!(a.header("allow"), Some("OPTIONS,PUT"), "{path}");
        }
        // http-api.md §9.20, `w20`
        let sent = r#"{"Node":"n","Address":"x","ID":"x"}"#;
        let text = "Bad node ID: uuid string is wrong length".to_owned();
        assert_eq!(write(&host.app, REGISTER, sent).await, (500, text));
    });
}

// req: API-001, API-003, CAT-001
#[test]
fn the_body_names_the_datacenter() {
    on_host("", async |host| {
        for path in [REGISTER, DEREGISTER] {
            // http-api.md §9.14
            for (query, dc, want) in [
                ("?dc=nope", "", done()),
                ("?dc=nope", "unsu-ref", done()),
                ("", "nope", (500, "No path to datacenter".into())),
                (
                    "?dc=unsu-ref",
                    "nope",
                    (500, "No path to datacenter".into()),
                ),
            ] {
                let body = json!({ "Node": "n", "Address": "x", "Datacenter": dc });
                let got = write(&host.app, &format!("{path}{query}"), body.to_string()).await;
                assert_eq!(got, want, "{path}{query} {dc}");
            }
        }
    });
}

// req: API-003
#[test]
fn namespace_has_its_own_text() {
    on_server("", async |app| {
        // http-api.md §9.14, §9.20
        for (path, body) in [
            (REGISTER, r#"{"Node":"n","Address":"x",KEY}"#),
            (DEREGISTER, r#"{"Node":"n",KEY}"#),
            (
                REGISTER,
                r#"{"Node":"n","Address":"x","Service":{"Service":"s",KEY}}"#,
            ),
            (
                REGISTER,
                r#"{"Node":"n","Address":"x","Check":{"Name":"c",KEY}}"#,
            ),
        ] {
            for (key, sent, end) in [
                (
                    "Namespace",
                    r#""x""#,
                    " - Namespaces are a Consul Enterprise feature",
                ),
                // Log `w17`
                ("namespace", r#""x""#, ""),
                ("NAMESPACE", r#""""#, ""),
                ("nameSpace", "null", ""),
                ("Partition", r#""x""#, ""),
                ("WriteRequest", "{}", ""),
            ] {
                let body = body.replace("KEY", &format!("\"{key}\":{sent}"));
                let want = format!("Request decode failed: json: unknown field \"{key}\"{end}");
                assert_eq!(write(&app, path, body.clone()).await, (400, want), "{body}");
            }
        }
        assert_eq!(get(&app, "/v1/catalog/nodes").await.text(), "[]");
    });
}

// req: API-001, API-003, CAT-001
#[test]
fn a_deregistration_answers_as_recorded() {
    on_host("", async |host| {
        // http-api.md §9.14, §9.19
        let log = include_str!("../../../fixtures/api/server-agent/logs/w17-1.txt");
        let log = log.split("\n== 2. ").next().unwrap();
        let mut seen = 0;
        for line in log.lines().filter(|line| line.starts_with("  {")) {
            let (sent, answer) = line.trim_start().split_once("}: ").unwrap();
            let (code, answer) = answer.split_once(" '").unwrap();
            let (text, left) = answer.rsplit_once("'; node").unwrap();
            let checks = json!([{ "Name": "nc" }, { "Name": "sc", "ServiceID": "s" }]);
            let body = json!({ "Node": "n", "Address": "192.0.2.1", "Service": { "Service": "s" },
                "Checks": checks });
            register(&host.server, body).await;
            let got = write(&host.app, DEREGISTER, format!("{sent}}}")).await;
            assert_eq!(got, (code.parse().unwrap(), text.to_owned()), "{sent}");
            let node = get(&host.app, "/v1/catalog/node/n").await.json();
            let got = if node.is_null() {
                " gone".to_owned()
            } else {
                let services: Vec<_> = node["Services"].as_object().unwrap().keys().collect();
                let checks = get(&host.app, "/v1/health/node/n").await.json();
                let checks = checks.as_array().unwrap().iter();
                let checks: Vec<_> = checks.map(|c| c["CheckID"].as_str().unwrap()).collect();
                format!(", services {services:?}, checks {checks:?}").replace('"', "'")
            };
            assert_eq!(got, left, "{sent}");
            seen += 1;
        }
        assert_eq!(seen, 55);
    });
}

// req: API-002, CAT-001
#[test]
fn a_type_comes_from_the_definition() {
    on_server("", async |app| {
        // http-api.md §9.4
        let cases = [
            (r#""TTL":"10s""#, "ttl"),
            (r#""AliasNode":"x""#, "alias"),
            (r#""AliasService":"x""#, "alias"),
            (r#""ScriptArgs":["x"]"#, "script"),
            (r#""Interval":"1s","HTTP":"x""#, "http"),
            (r#""Interval":"1s","TCP":"x""#, "tcp"),
            (r#""Interval":"1s","UDP":"x""#, "udp"),
            (r#""Interval":"1s","GRPC":"x""#, "grpc"),
            (r#""Interval":"1s","H2PING":"x""#, "h2ping"),
            (r#""Interval":"1s","OSService":"x""#, "os_service"),
            (r#""HTTP":"x""#, ""),
            (r#""Interval":"1s","DockerContainerID":"x""#, ""),
            (r#""HTTP":"x","TTL":"10s""#, "ttl"),
            (r#""Interval":"1s","HTTP":"x","TTL":"10s""#, "http"),
            (r#""Interval":"1s","GRPC":"x","HTTP":"x""#, "grpc"),
            (r#""Interval":"1s","HTTP":"x","TCP":"x""#, "http"),
            (r#""Interval":"1s","TCP":"x","UDP":"x""#, "tcp"),
        ];
        let mut checks: Vec<_> = cases
            .iter()
            .map(|(definition, want)| (format!(r#""Definition":{{{definition}}}"#), *want))
            .collect();
        checks.push((r#""Type":"x","Definition":{"TTL":"10s"}"#.into(), "x"));
        checks.push((r#""Definition":null"#.into(), ""));
        for (sent, want) in &checks {
            for check in [
                format!(r#""Check":{{"Name":"c",{sent}}}"#),
                format!(r#""Checks":[{{"Name":"a"}},{{"Name":"c",{sent}}}]"#),
            ] {
                let body = format!(r#"{{"Node":"n","Address":"x",{check}}}"#);
                assert_eq!(write(&app, REGISTER, body).await, done(), "{sent}");
                let checks = get(&app, "/v1/health/node/n?filter=Name==c").await.json();
                assert_eq!(checks[0]["Type"], *want, "{check}");
            }
        }
    });
}

// req: API-003, CAT-001
#[test]
fn metadata_limits_over_http() {
    on_server("", async |app| {
        let pairs = |n: usize| -> Value { (0..n).map(|i| (format!("k{i}"), json!("v"))).collect() };
        let (key, value) = ("k".repeat(129), "v".repeat(513));
        // http-api.md §4.3.1
        for (meta, reason) in [
            (
                pairs(65),
                "Node metadata cannot contain more than 64 key/value pairs".to_owned(),
            ),
            (
                json!({ "": "v" }),
                "Couldn't load metadata pair ('', 'v'): Key cannot be blank".to_owned(),
            ),
            (
                json!({ &key: "v" }),
                format!(
                    "Couldn't load metadata pair ('{key}', 'v'): Key is too long \
                     (limit: 128 characters)"
                ),
            ),
            (
                json!({ "k": value }),
                format!(
                    "Couldn't load metadata pair ('k', '{value}'): Value is too long \
                     (limit: 512 characters)"
                ),
            ),
        ] {
            let body = json!({ "Node": "n1", "Address": "x",
                "Service": { "ID": "s1", "Service": "s", "Meta": meta } });
            let text = format!(
                "failed inserting service: Invalid Service Meta for node n1 and serviceID s1: \
                 {reason}"
            );
            assert_eq!(write(&app, REGISTER, body.to_string()).await, (500, text));
            assert_eq!(get(&app, "/v1/catalog/node/n1").await.text(), "null");
        }
        // ruling: M5-Q72: a limit of unsu.
        let body = json!({ "Node": "n1", "Address": "x", "NodeMeta": pairs(65) });
        let text = "the node has 65 pairs of metadata, at most 64 are allowed".to_owned();
        assert_eq!(write(&app, REGISTER, body.to_string()).await, (500, text));
        let body = json!({ "Node": "n1", "Address": "x", "NodeMeta": pairs(64) });
        assert_eq!(write(&app, REGISTER, body.to_string()).await, done());
    });
}

// req: API-003, CAT-001
#[test]
fn several_faults_of_ports_are_one_text() {
    on_server("", async |app| {
        let body = r#"{"Node":"n","Address":"x","Service":{"Service":"s","Kind":"connect-proxy",
            "Ports":[{"Name":"a","Port":80,"Default":true}],"Proxy":{"DestinationServiceName":"x"}}}"#;
        // http-api.md §9.20; `fixtures/api/server-agent/logs/w16-1.txt`
        let text = "2 errors occurred:\n\t* Ports cannot be set for a connect-proxy\n\t* Port or \
                    SocketPath must be set for a connect-proxy\n\n";
        assert_eq!(write(&app, REGISTER, body).await, (500, text.into()));
        assert_eq!(get(&app, "/v1/catalog/nodes").await.text(), "[]");
    });
}

// req: API-002, API-003, CAT-001
#[test]
fn numbers_in_a_config_are_shown_as_recorded() {
    on_host("", async |host| {
        let config = async || {
            let a = get(&host.app, "/v1/health/service/web").await;
            let (_, config) = a.text().split_once(r#""Config":{"#).unwrap();
            config.split_once('}').unwrap().0.to_owned()
        };
        // http-api.md §9.22
        for (sent, shown) in [
            ("5", "5"),
            ("5.0", "5"),
            ("1e2", "100"),
            ("-5", "-5"),
            ("-0", "-0"),
            ("9007199254740993", "9007199254740992"),
            ("18446744073709551615", "18446744073709552000"),
            ("9223372036854775807", "9223372036854776000"),
            ("100000000000000000000", "100000000000000000000"),
            ("1e21", "1e+21"),
            ("1e300", "1e+300"),
            ("0.000001", "0.000001"),
            ("0.0000001", "1e-7"),
        ] {
            let body = format!(
                r#"{{"Node":"n","Address":"x","Service":{{"Service":"web",
                    "Proxy":{{"Config":{{"k":{sent}}}}}}}}}"#
            );
            assert_eq!(write(&host.app, REGISTER, body).await, done(), "{sent}");
            assert_eq!(config().await, format!(r#""k":{shown}"#), "{sent}");
        }
        let body = r#"{"Service":{"Proxy":{"Config":{"k":1e400}}}}"#;
        let text = "Request decode failed: json: cannot unmarshal number 1e400 into Go struct field \
                    NodeService.Service.Proxy.Alias.Config of type float64";
        assert_eq!(write(&host.app, REGISTER, body).await, (400, text.into()));

        let body = json!({ "Node": "n", "Address": "x", "Service": { "Service": "web" } });
        let mut r: RegisterRequest = serde_json::from_value(body).unwrap();
        let integer = Opaque::Int(9_007_199_254_740_993);
        let config_of_r = [("k".to_owned(), integer)].into_iter().collect();
        r.service.as_mut().unwrap().proxy.config = Some(config_of_r);
        call::<IgnoredAny>(
            &host.server,
            unsu_rpc::Request::CatalogRegister(Box::new(r)),
        )
        .await;
        assert_eq!(config().await, r#""k":9007199254740993"#);
    });
}

// req: API-003, API-004
#[test]
fn writes_ignore_the_parameters_of_reads() {
    on_host("", async |host| {
        with_nodes(&host).await;
        // http-api.md §9.18
        for (path, body) in writes() {
            for (key, feature) in [("ns", "Namespaces"), ("partition", "Partitions")] {
                let got = write(&host.app, &format!("{path}?{key}=x"), body.to_string()).await;
                let text = format!(
                    "Invalid query parameter: \"{key}\" - {feature} are a Consul Enterprise feature"
                );
                assert_eq!(got, (400, text), "{path}");
            }
        }
        assert_eq!(written(&host).await, [false; 3]);
        for (i, (path, body)) in writes().into_iter().enumerate() {
            let want = if path == UPDATE {
                (200, String::new())
            } else {
                done()
            };
            for query in [
                "index=abc",
                "wait=abc",
                "stale&consistent",
                "max_stale=abc",
                "token=t",
            ] {
                let got = write(&host.app, &format!("{path}?{query}"), body.to_string()).await;
                assert_eq!(got, want, "{path}?{query}");
            }
            let mut r = with_body(request("PUT", path), body.to_string());
            let value = HeaderValue::from_static("max-age=abc");
            r.headers_mut().insert(header::CACHE_CONTROL, value);
            assert_eq!(outcome(&send(&host.app, r).await), want, "{path}");
            assert_eq!(written(&host).await, [true, i > 0, i > 1]);
        }
    });
}

// req: API-003, ARC-6
#[test]
fn a_cut_body_writes_nothing() {
    on_host("", async |host| {
        with_nodes(&host).await;
        // What a reply holds goes a little after it.
        support::wait_until("no write", || host.server.client_writes() == 0)
            .await
            .unwrap();
        let index = || host.server.metrics().borrow().last_log_index;
        let before = index();
        for (path, body) in writes() {
            // ruling: M5-Q48: the JSON is complete, and then the connection breaks.
            let got = write(&host.app, path, cut(body.to_string())).await;
            // http-api.md §9.23
            let text = "Request decode failed: unexpected EOF";
            assert_eq!(got, (400, text.into()), "{path}");
        }
        assert_eq!(host.server.client_writes(), 0);
        assert_eq!((index(), written(&host).await), (before, [false; 3]));
    });
}

// req: API-003, ARC-6
#[test]
fn null_is_an_empty_object() {
    on_server("", async |app| {
        // ruling: M5-Q46; `{"Node":"n"}`: M5-Q24
        for (path, body, text) in [
            (REGISTER, "null", "Must provide node"),
            (DEREGISTER, "null", "Must provide node"),
            (UPDATE, "null", "invalid coordinate"),
            (UPDATE, r#"{"Node":"n"}"#, "invalid coordinate"),
        ] {
            assert_eq!(write(&app, path, body).await, (500, text.into()), "{path}");
        }
    });
}

// req: API-002, CAT-001
#[test]
fn what_is_stored_is_shown() {
    on_host("", async |host| {
        let body = |node: &str| {
            json!({ "Node": node, "Address": "192.0.2.1", "Service": { "Service": "web" },
                "Checks": [{ "Name": "c" }, { "Name": "s", "ServiceID": "web" }] })
        };
        let sent = body("by-http").to_string();
        assert_eq!(write(&host.app, REGISTER, sent).await, done());
        register(&host.server, body("by-call")).await;
        let indexes = Regex::new(r#""(Create|Modify)Index":\d+"#).unwrap();
        // What `path` shows of each node; `path` lists both, or is that of one.
        let shown = async |path: &str| -> Value {
            let mut shown = Vec::new();
            for node in ["by-http", "by-call"] {
                let path = path.replace("NODE", node);
                let text = get(&host.app, &path).await.text().replace(node, "n");
                let text = indexes.replace_all(&text, r#""I":0"#);
                shown.push(serde_json::from_str::<Value>(&text).unwrap());
            }
            assert_eq!(shown[0], shown[1], "{path}");
            shown.remove(0)
        };
        // http-api.md §9.4, the last table; §9.14
        let service = shown("/v1/catalog/service/web?filter=Node==%22NODE%22").await;
        assert_eq!(service[0]["ServiceTags"], json!([]));
        assert_eq!(service[0]["ServiceMeta"], json!({}));
        assert_eq!(service[0]["NodeMeta"], Value::Null);
        let node = shown("/v1/catalog/node/NODE").await;
        assert_eq!(node["Node"]["Meta"], Value::Null);
        assert_eq!(node["Services"]["web"]["Meta"], Value::Null);
        let health = shown("/v1/health/service/web?filter=Node.Node==%22NODE%22").await;
        assert_eq!(health[0]["Node"]["Meta"], Value::Null);
        assert_eq!(health[0]["Service"]["Meta"], Value::Null);
        assert_eq!(health[0]["Checks"].as_array().unwrap().len(), 2);
    });
}

// req: API-003, API-008
#[test]
fn write_routes_have_the_general_limit() {
    const MAX: usize = 524_288;
    on_host("", async |host| {
        with_nodes(&host).await;
        let padded = |body: &Value, len: usize| {
            let body = body.to_string();
            let spaces = " ".repeat(len - body.len());
            body + &spaces
        };
        for (path, body) in writes() {
            let a = send_body(&host.app, "PUT", path, padded(&body, MAX + 1)).await;
            // http-api.md §9.14
            let text = "Request body too large, max size: 524288 bytes";
            assert_eq!(outcome(&a), (413, text.into()), "{path}");
            assert_eq!(a.header("connection"), Some("close"), "{path}");
            assert_eq!(a.header("x-consul-default-acl-policy"), None, "{path}");
        }
        assert_eq!(written(&host).await, [false; 3]);
        for (path, body) in writes() {
            let a = send_body(&host.app, "PUT", path, padded(&body, MAX)).await;
            assert_eq!(a.status, 200, "{path}");
        }
        assert_eq!(written(&host).await, [true; 3]);

        let body = |output: &str| json!({ "Node": "big", "Address": "x", "Check": { "Name": "c", "Output": output } });
        let output = "o".repeat(MAX - body("").to_string().len());
        let sent = body(&output).to_string();
        assert_eq!(sent.len(), MAX);
        assert_eq!(write(&host.app, REGISTER, sent).await, done());
        let checks = get(&host.app, "/v1/health/node/big").await.json();
        assert_eq!(checks[0]["Output"], output);
    });
}

// req: API-001, API-003, WIRE-004
#[test]
fn a_follower_answers_as_the_leader() {
    let limits = "limits {\n  http_max_request_body_size = 8000000\n}\n";
    on_three(limits, async |t| {
        let named = vec![json!({ "Name": "c".repeat(4096) }); 600];
        let grows = json!({ "Node": "n", "Address": "x", "Checks": named });
        for (host, prefix) in [(&t.leader, ""), (&t.follower, "rpc error making call: ")] {
            // ruling: M5-Q50: 2.5 MB that would be 5.2 MB, each name as an ID too.
            let got = write(&host.app, REGISTER, grows.to_string()).await;
            assert_eq!(got, (413, REQUEST_TOO_LARGE.into()), "{prefix}");
            // ruling: M5-Q67
            let long = json!({ "Node": "n".repeat(513), "Address": "x" });
            let text = "the name of the node has 513 bytes, at most 512 are allowed";
            let got = write(&host.app, REGISTER, long.to_string()).await;
            assert_eq!(got, (500, format!("{prefix}{text}")));
            // http-api.md §9.6; `fixtures/api/server-agent/logs/f3-1.txt`
            for path in [REGISTER, DEREGISTER] {
                let text = format!("{prefix}Must provide node");
                assert_eq!(write(&host.app, path, "{}").await, (500, text), "{path}");
            }
            // Both come before the way to the leader is taken (§9.6, §9.14).
            let nope = r#"{"Node":"n","Address":"x","Datacenter":"nope"}"#;
            for path in [REGISTER, DEREGISTER] {
                let want = (500, "No path to datacenter".into());
                assert_eq!(write(&host.app, path, nope).await, want, "{path}");
            }
            let text = "deregistering peer-imported catalog objects is not supported";
            let got = write(&host.app, DEREGISTER, r#"{"PeerName":"p"}"#).await;
            assert_eq!(got, (500, text.into()), "{prefix}");
            let short = recorded("coordinate", "update-short-vec").body.to_string();
            let text = format!("{prefix}incompatible coordinate");
            assert_eq!(write(&host.app, UPDATE, short).await, (500, text));
        }
        let nodes = async || get(&t.leader.app, "/v1/catalog/nodes").await.json();
        assert_eq!(nodes().await, json!([]));
        let body = r#"{"Node":"n","Address":"x"}"#;
        assert_eq!(write(&t.follower.app, REGISTER, body).await, done());
        assert_eq!(nodes().await[0]["Node"], "n");
    });
}

// req: API-003, WIRE-001, WIRE-004
#[test]
fn the_deepest_bodies_go_through_a_follower() {
    // rulings: M5-Q61, M5-Q86: what the API takes, the leader takes from a follower.
    on_three("", async |t| {
        let lists = format!(r#""a":{}{}"#, "[".repeat(196), "]".repeat(196));
        let config = format!(r#"{{"Service":"config","Proxy":{{"Config":{{{lists}}}}}}}"#);
        let sidecars = |n: usize| {
            let open = r#","Connect":{"SidecarService":{"Name":"s""#.repeat(n);
            format!(r#"{{"Service":"web"{open}{}}}"#, "}}".repeat(n))
        };
        for service in [config, sidecars(19)] {
            let body = format!(r#"{{"Node":"n","Address":"192.0.2.1","Service":{service}}}"#);
            assert_eq!(write(&t.follower.app, REGISTER, body).await, done());
        }
        let set = format!(r#"{{"Verb":"set","Node":"n","Service":{}}}"#, sidecars(18));
        let (status, text) = write(
            &t.follower.app,
            "/v1/txn",
            format!(r#"[{{"Service":{set}}}]"#),
        )
        .await;
        assert_eq!(status, 200, "{text}");
        t.converged().await;
        for host in [&t.leader, &t.follower] {
            // Too deep for `Answer::json`.
            let shown = get(&host.app, "/v1/catalog/node/n?stale").await;
            assert_eq!(shown.status, 200, "{}", shown.text());
            assert!(shown.text().contains(&lists), "{}", shown.text());
            assert_eq!(shown.text().matches(r#""SidecarService":{"#).count(), 18);
        }
    });
}

// req: API-003, WIRE-001, ARC-6
#[test]
fn what_one_request_nests_can_be_read_back() {
    // ruling: M5-Q92: an answer has more levels around an object than its request had.
    on_host("", async |host| {
        let service = |lists: usize| {
            let nested = (1..lists).fold(Opaque::Array(vec![]), |a, _| Opaque::Array(vec![a]));
            let mut service = NodeService {
                id: "web".into(),
                service: "web".into(),
                ..NodeService::default()
            };
            service.proxy.config = Some([("a".to_owned(), nested)].into_iter().collect());
            service
        };
        // Four levels around the lists, and seven.
        let register = |lists: usize| {
            support::enc(&RegisterRequest {
                node: "n".into(),
                address: "192.0.2.1".into(),
                service: Some(Box::new(service(lists))),
                ..RegisterRequest::default()
            })
        };
        let txn = |lists: usize| {
            let set = TxnServiceOp {
                verb: "set".into(),
                node: "n".into(),
                service: service(lists),
            };
            support::enc(&TxnRequest {
                ops: Some(vec![TxnOp {
                    service: Some(Box::new(set)),
                    ..TxnOp::default()
                }]),
                ..TxnRequest::default()
            })
        };
        let requests = [
            ("Catalog.Register", register(236), register(237)),
            ("Txn.Apply", txn(233), txn(234)),
        ];
        for (method, deepest, deeper) in requests {
            let to = support::addr(1);
            support::rpc(&to, method, &deepest).await.unwrap();
            let e = support::rpc(&to, method, &deeper).await.unwrap_err();
            assert!(e.to_string().contains("codec.decoder: "), "{method}: {e}");
            let lists = if method == "Txn.Apply" { 233 } else { 236 };
            let lists = format!(r#""a":{}{}"#, "[".repeat(lists), "]".repeat(lists));
            for path in [
                "/v1/catalog/node/n",
                "/v1/catalog/service/web",
                "/v1/health/service/web",
            ] {
                let shown = get(&host.app, path).await;
                assert_eq!(shown.status, 200, "{method}, {path}: {}", shown.text());
                assert!(shown.text().contains(&lists), "{method}, {path}");
            }
            let read = r#"[{"Service":{"Verb":"get","Node":"n","Service":{"ID":"web"}}}]"#;
            let (status, text) = write(&host.app, "/v1/txn", read).await;
            assert_eq!(status, 200, "{method}: {text}");
            assert!(text.contains(&lists), "{method}");
        }
    });
}
