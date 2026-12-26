//! What every route shares, and the status routes (http-api.md §3, §4.1, §9).
#![allow(clippy::unwrap_used, clippy::panic)] // test-only crate

mod common;

use std::io::{Read as _, Seek as _};
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::{HeaderValue, Request, Uri, Version, header};
use common::{
    Answer, assert_steps, get, on_server, recorded, request, same, same_body, send, send_body,
};
use proptest::prelude::*;
use proptest::strategy::ValueTree as _;
use proptest::test_runner::TestRunner;
use serde_json::json;
use unsu_http::ConnInfo;

const LEADER: &str = "/v1/status/leader";
const TEXT: Option<&str> = Some("text/plain; charset=utf-8");

fn with(mut r: Request<Body>, name: header::HeaderName, value: &str) -> Request<Body> {
    r.headers_mut().append(name, value.parse().unwrap());
    r
}

/// Without the headers of a known route (http-api.md §3.1).
fn assert_bare(a: &Answer, what: &str) {
    assert_eq!(a.header("vary"), None, "{what}");
    assert_eq!(a.header("x-consul-default-acl-policy"), None, "{what}");
}

// req: API-002
#[test]
fn the_comparison_knows_null_from_nothing() {
    // The recorder writes `null` for the text `null` and for an empty body (http-api.md §9.3).
    let node = recorded("catalog", "node-unknown");
    assert!(same_body(&node, b"null") && !same_body(&node, b""));
    for (scenario, step) in [
        ("conventions", "get-missing"),
        ("conventions", "method-options"),
    ] {
        let empty = recorded(scenario, step);
        assert!(
            same_body(&empty, b"") && !same_body(&empty, b"null"),
            "{step}"
        );
    }
}

// req: API-002
#[test]
fn a_masked_index_is_a_number() {
    let index = json!({ "ModifyIndex": "<index:1>" });
    assert!(same(&index, &json!({ "ModifyIndex": 5 })));
    for other in [json!("5"), json!(0), json!(1.5), json!(null), json!([5])] {
        assert!(!same(&index, &json!({ "ModifyIndex": other })), "{other}");
    }
    assert!(!same(&json!("<addr>"), &json!(["127.0.0.1:8300"])));
    assert!(same(&json!("<volatile>"), &json!({ "a": 1 })));
}

// req: API-001, API-004, API-009
#[test]
fn status_routes_answer_as_recorded() {
    on_server("", async |app| {
        assert_steps(&app, "status", &["leader-unknown-dc", "leader-put"]).await;
        for (path, want) in [
            (LEADER, r#""s1:8300""#),
            ("/v1/status/leader?dc=unsu-ref", r#""s1:8300""#),
            ("/v1/status/peers", r#"["s1:8300"]"#),
        ] {
            let a = get(&app, path).await;
            assert_eq!((a.status.as_u16(), a.text()), (200, want), "{path}");
            assert_eq!(a.header("content-type"), Some("application/json"));
            assert_eq!(a.header("vary"), Some("Accept-Encoding"));
            assert_eq!(a.header("x-consul-default-acl-policy"), Some("allow"));
            assert_eq!(a.header("x-consul-index"), None);
        }
    });
}

// req: API-001, API-003
#[test]
fn methods_answer_as_recorded() {
    on_server("", async |app| {
        let steps = ["method-head", "method-options", "method-put-on-get-route"];
        assert_steps(&app, "conventions", &steps).await;
    });
}

// req: API-001, API-003
#[test]
fn unknown_paths_answer_as_recorded() {
    on_server("", async |app| {
        let steps = [
            "unknown-path",
            "trailing-slash",
            "v1-root",
            "root",
            "unknown-version",
        ];
        assert_steps(&app, "conventions", &steps).await;
    });
}

// req: API-004
#[test]
fn status_routes_ignore_ns_and_partition() {
    on_server("", async |app| {
        let a = get(&app, "/v1/status/leader?ns=default&partition=x").await;
        assert_eq!(a.status, 200);
    });
}

// req: API-004, API-006
#[test]
fn status_routes_check_the_read_parameters() {
    on_server("", async |app| {
        for route in [LEADER, "/v1/status/peers"] {
            for (query, want) in [
                ("index=abc", "Invalid index"),
                ("wait=abc", "Invalid wait time"),
                (
                    "stale&consistent",
                    "Cannot specify ?stale with ?consistent, conflicting semantics.",
                ),
            ] {
                let a = get(&app, &format!("{route}?{query}")).await;
                assert_eq!(
                    (a.status.as_u16(), a.text()),
                    (400, want),
                    "{route} {query}"
                );
            }
        }
    });
}

// req: API-003
#[test]
fn a_query_that_does_not_parse_is_an_empty_500() {
    on_server("", async |app| {
        for query in ["dc=%zz", "a;b", "a=%2"] {
            let a = get(&app, &format!("{LEADER}?{query}")).await;
            assert_eq!((a.status.as_u16(), a.text()), (500, ""), "{query}");
            assert_eq!(a.header("content-type"), TEXT);
            assert_eq!(a.header("vary"), Some("Accept-Encoding"));
            assert_eq!(a.header("x-consul-default-acl-policy"), Some("allow"));
        }
        let a = get(&app, "/v1/status/leader?dc=%ff").await;
        assert_eq!(
            (a.status.as_u16(), a.text()),
            (500, "No path to datacenter")
        );
    });
}

// req: API-003
#[test]
fn the_query_string_comes_before_the_method() {
    on_server("", async |app| {
        // http-api.md §9.12.
        for method in ["PUT", "PATCH", "OPTIONS"] {
            let a = send(&app, request(method, &format!("{LEADER}?a=%zz"))).await;
            assert_eq!((a.status.as_u16(), a.text()), (500, ""), "{method}");
            assert_eq!(a.header("allow"), None);
        }
        let a = send(&app, request("PUT", "/v1/kv/a?a=%zz&ns=x")).await;
        assert_eq!((a.status.as_u16(), a.text()), (500, ""));
        // The method before `ns`.
        let a = send(&app, request("PATCH", "/v1/kv/a?ns=x")).await;
        assert_eq!(a.status, 405);
    });
}

// req: API-003, SEC-010
#[test]
fn malformed_hosts_answer_as_recorded() {
    for hcl in ["", "compat_mode = true"] {
        on_server(hcl, async |app| {
            let hosts: [(&[&str], &str); 4] = [
                (&[], "400 Bad Request: missing required Host header"),
                (&["a b"], "400 Bad Request: malformed Host header"),
                (&["a/b"], "400 Bad Request: malformed Host header"),
                (&["127.0.0.1", "127.0.0.1"], "400 Bad Request"),
            ];
            for (hosts, want) in hosts {
                for (method, path) in [("GET", LEADER), ("PUT", LEADER), ("GET", "/v1/nope")] {
                    for local in ["127.0.0.1:8500", "10.0.0.5:8500"] {
                        let mut r = request(method, path);
                        r.headers_mut().remove(header::HOST);
                        for host in hosts {
                            r = with(r, header::HOST, host);
                        }
                        let client = "192.0.2.9:40000".parse().unwrap();
                        r.extensions_mut()
                            .insert(ConnInfo::new(client, local.parse().unwrap()));
                        let a = send(&app, r).await;
                        let what = format!("{hosts:?} {method} {path} {local}");
                        assert_eq!((a.status.as_u16(), a.text()), (400, want), "{what}");
                        assert_eq!(a.header("content-type"), TEXT);
                        assert_eq!(a.header("connection"), Some("close"));
                        assert_eq!(a.header("allow"), None, "{what}");
                        assert_bare(&a, &what);
                    }
                }
            }
            let mut empty = request("GET", LEADER);
            empty
                .headers_mut()
                .insert(header::HOST, HeaderValue::from_static(""));
            assert_eq!(send(&app, empty).await.status, 200);
            let mut old = request("GET", LEADER);
            *old.version_mut() = Version::HTTP_10;
            old.headers_mut().remove(header::HOST);
            assert_eq!(send(&app, old).await.status, 200);
        });
    }
}

// req: API-003, API-008
#[test]
fn paths_answer_as_recorded() {
    on_server("", async |app| {
        for path in ["/v1/status/leader%zz", "/v1/nope%2", "/%", "/v1//%zz"] {
            for method in ["GET", "PUT", "DELETE"] {
                let a = send(&app, request(method, path)).await;
                assert_eq!((a.status.as_u16(), a.text()), (400, "400 Bad Request"));
                assert_eq!(a.header("content-type"), TEXT);
                assert_eq!(a.header("connection"), Some("close"));
                assert_bare(&a, path);
            }
        }
        for sign in [
            "%0A",
            "%00",
            "%09",
            "%1F",
            "%7F",
            "%C2%85",
            "%E2%80%8B",
            "%C2%A0",
        ] {
            for path in [format!("{LEADER}{sign}"), format!("/v1//{sign}x")] {
                for method in ["GET", "PUT", "DELETE"] {
                    let a = send(&app, request(method, &path)).await;
                    assert_eq!((a.status.as_u16(), a.text()), (400, ""), "{path}");
                    let names: Vec<_> = a.headers.keys().map(header::HeaderName::as_str).collect();
                    assert_eq!(names, ["content-length"], "{path}");
                }
            }
        }
        for sign in [
            "%F0%9F%98%80",
            "%20",
            "%ff",
            "%85",
            "a+b",
            "%2F%2F",
            "%2E%2E",
        ] {
            let a = get(&app, &format!("/v1/{sign}")).await;
            assert_eq!(a.status, 404, "{sign}");
        }
        // Route names match as sent (http-api.md §9.3; ruling M5-Q16).
        for path in [
            "/v1/status%2Fleader",
            "/v1/%73tatus/leader",
            "/v1/Status/leader",
        ] {
            assert_eq!(get(&app, path).await.status, 404, "{path}");
        }
        // The query is not looked at.
        assert_eq!(get(&app, "/v1/status/leader?a=%0A//b").await.status, 200);
        redirects(&app).await;
    });
}

async fn redirects(app: &Router) {
    for (path, to) in [
        ("//v1/status/leader?a=b", "/v1/status/leader?a=b"),
        ("/v1/x/../status/leader", "/v1/status/leader"),
        ("/v1/./status/leader", "/v1/status/leader"),
        ("/v1/kv//a", "/v1/kv/a"),
        ("/v1/kv/../b", "/v1/b"),
        ("/v1/kv/..", "/v1"),
        ("/v1/kv//", "/v1/kv/"),
        ("/..", "/"),
        // ruling: M5-Q16: the encoding stays as sent.
        ("/v1/kv//a%2Fb%20", "/v1/kv/a%2Fb%20"),
        ("/./%5Cevil.example", "/%5Cevil.example"),
        ("/.//\\evil.example", "/%5Cevil.example"),
        ("//evil.example/v1", "/evil.example/v1"),
        ("///evil.example/", "/evil.example/"),
        ("/v1//\"x", "/v1/%22x"),
        ("/v1//\u{e9}", "/v1/%C3%A9"),
    ] {
        for method in ["GET", "PUT", "DELETE"] {
            let a = send(app, request(method, path)).await;
            let what = format!("{method} {path}");
            assert_eq!(a.status, 307, "{what}");
            assert_eq!(a.header("location"), Some(to), "{what}");
            assert_bare(&a, &what);
            let (body, kind) = if method == "GET" {
                let body = format!("<a href=\"{to}\">Temporary Redirect</a>.\n\n");
                (body, Some("text/html; charset=utf-8"))
            } else {
                (String::new(), None)
            };
            assert_eq!(
                (a.text(), a.header("content-type")),
                (&*body, kind),
                "{what}"
            );
        }
    }
    let a = get(app, "/v1/kv//a?raw&x=1").await;
    assert_eq!(a.header("location"), Some("/v1/kv/a?raw&x=1"));
    let link = "<a href=\"/v1/kv/a?raw&amp;x=1\">Temporary Redirect</a>.\n\n";
    assert_eq!(a.text(), link);
}

// req: API-008
#[test]
fn the_unprintable_filter_can_be_turned_off() {
    on_server("disable_http_unprintable_char_filter = true", async |app| {
        assert_eq!(get(&app, "/v1/status/leader%0A").await.status, 404);
        assert_eq!(get(&app, "/v1/%zz").await.status, 400);
        let a = get(&app, "/v1//%0A").await;
        assert_eq!(a.header("location"), Some("/v1/%0A"));
    });
}

// req: API-008
#[test]
fn an_error_text_is_compressed() {
    on_server("", async |app| {
        let path = format!("{LEADER}?max_stale={}", "x".repeat(2_000));
        let plain = get(&app, &path).await;
        assert_eq!(plain.header("content-encoding"), None);
        let r = with(request("GET", &path), header::ACCEPT_ENCODING, "gzip");
        let a = send(&app, r).await;
        assert_eq!((a.status, plain.status.as_u16()), (plain.status, 400));
        assert_eq!(a.header("content-encoding"), Some("gzip"));
        assert_eq!(a.header("content-type"), TEXT);
        assert_eq!(a.header("vary"), Some("Accept-Encoding"));
        let length = a.body.len().to_string();
        assert_eq!(a.header("content-length"), Some(length.as_str()));
        let mut text = String::new();
        let mut gz = flate2::read::GzDecoder::new(&*a.body);
        gz.read_to_string(&mut text).unwrap();
        assert_eq!(text, plain.text());
    });
}

// req: API-004
#[test]
fn tokens_are_accepted_and_ignored() {
    on_server("", async |app| {
        let steps = ["token-header", "token-bearer", "token-query"];
        assert_steps(&app, "conventions", &steps).await;
    });
}

// req: API-004
#[test]
fn pretty_indents_by_four() {
    on_server("", async |app| {
        let a = get(&app, "/v1/status/peers?pretty").await;
        assert_eq!(a.text(), "[\n    \"s1:8300\"\n]\n");
        assert_eq!(a.header("content-length"), Some("18"));
        // Only JSON is indented.
        let a = get(&app, "/v1/status/peers?pretty&index=abc").await;
        assert_eq!(a.text(), "Invalid index");
    });
}

const OWN: &str = r#"http_config {
  response_headers {
    "X-A" = "1"
    "Vary" = "own"
    "Content-Type" = "own/type"
    "x-b" = "1"
    "X-B" = "2"
    "X-C" = "é"
  }
}"#;

// req: API-008
#[test]
fn response_headers_follow_the_recording() {
    on_server(OWN, async |app| {
        let json = "application/json";
        let empty = "application/json; charset=utf-8";
        let text = "text/plain; charset=utf-8";
        for (method, path, status, content_type) in [
            ("GET", LEADER, 200, json),
            ("OPTIONS", LEADER, 200, empty),
            ("GET", "/v1/nope", 404, text),
            ("GET", "/v2/x", 404, text),
            ("PUT", LEADER, 405, text),
            ("GET", "/v1/status/leader?index=abc", 400, text),
            ("GET", "/v1/status/leader?dc=nope", 500, text),
            ("GET", "/", 200, text),
        ] {
            let a = send(&app, request(method, path)).await;
            let what = format!("{method} {path}");
            assert_eq!(a.status, status, "{what}");
            assert_eq!(a.header("x-a"), Some("1"), "{what}");
            assert_eq!(a.header("vary"), Some("own"), "{what}");
            assert_eq!(a.header("content-type"), Some(content_type), "{what}");
            assert_eq!(a.header("x-b"), Some("1"), "{what}");
            assert_eq!(a.headers["x-c"].as_bytes(), "é".as_bytes(), "{what}");
        }
        let evil = with(request("PUT", LEADER), header::ORIGIN, "null");
        let a = send(&app, evil).await;
        assert_eq!((a.status.as_u16(), a.header("vary")), (403, Some("own")));
        assert_eq!((a.header("x-a"), a.header("x-b")), (Some("1"), Some("1")));
        assert_eq!(a.header("content-type"), Some(text));
        for hosts in [&[][..], &["a b"], &["localhost", "localhost"]] {
            let mut r = request("GET", LEADER);
            r.headers_mut().remove(header::HOST);
            for host in hosts {
                r = with(r, header::HOST, host);
            }
            assert_no_own(&send(&app, r).await, 400);
        }
        for (path, status) in [("/v1//x", 307), ("/v1/%0A", 400), ("/v1/%zz", 400)] {
            assert_no_own(&get(&app, path).await, status);
        }
    });
}

fn assert_no_own(a: &Answer, status: u16) {
    assert_eq!(a.status, status);
    for name in ["x-a", "x-b", "x-c"] {
        assert_eq!(a.headers.get(name), None);
    }
    assert_ne!(a.header("content-type"), Some("own/type"));
    assert_bare(a, "own headers");
}

/// Request targets out of what paths and queries are made of, and bytes that are not.
fn target() -> impl Strategy<Value = Vec<u8>> {
    let piece = prop_oneof![
        4 => prop::sample::select(vec![
            "/", "/", "/v1", "/status", "/leader", LEADER, "/.", "/..", "//", ".", "*",
            "\\", "%", "%2", "%2F", "%5C", "%2e", "%00", "%zz", "%ff", "?", "?", "&", ";", "=",
            "+", "#", "dc=", "index=", "wait=", "pretty", "stale", "http:", "\u{1f600}",
        ])
        .prop_map(|s| s.as_bytes().to_vec()),
        1 => any::<u8>().prop_map(|b| vec![b]),
        1 => any::<u8>().prop_map(|b| format!("%{b:02x}").into_bytes()),
    ];
    let pieces = prop::collection::vec(piece, 0..12).prop_map(|p| p.concat());
    prop_oneof![
        pieces.clone(),
        pieces.prop_map(|p| [b"/", p.as_slice()].concat()),
    ]
}

async fn any_target(app: &Router, uri: Uri, method: &str) {
    let mut r = request(method, "/");
    *r.uri_mut() = uri.clone();
    let a = send(app, r).await;
    let status = a.status.as_u16();
    let known = [200, 307, 400, 403, 404, 405, 500].contains(&status);
    assert!(known, "{status}: {method} {uri:?}");
    if let Some(to) = a.headers.get(header::LOCATION) {
        let to = to.to_str().unwrap();
        let local = to.starts_with('/') && !to.starts_with("//") && !to.starts_with("/\\");
        assert!(local, "{to:?}: {method} {uri:?}");
        // The way does not go on from there.
        assert_ne!(get(app, to).await.status, 307, "{to:?}: {uri:?}");
    }
}

// req: ARC-6, API-003
#[test]
fn odd_paths_never_panic() {
    on_server("", async |app| {
        let mut runner = TestRunner::default();
        let input = (
            target(),
            prop::sample::select(vec!["GET", "PUT", "DELETE", "HEAD", "CONNECT"]),
        );
        let mut sent = 0;
        while sent < 2_000 {
            let (bytes, method) = input.new_tree(&mut runner).unwrap().current();
            if let Ok(uri) = Uri::from_maybe_shared(Bytes::from(bytes)) {
                any_target(&app, uri, method).await;
                sent += 1;
            }
        }
    });
}

// req: SEC-004
#[test]
fn no_token_reaches_the_log() {
    on_server("", async |app| {
        let file = Arc::new(tempfile::tempfile().unwrap());
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(Arc::clone(&file))
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        for path in [LEADER, "/v1/status/leader?index=abc", "/v1/nope", "/v1//x"] {
            let sep = if path.contains('?') { '&' } else { '?' };
            let r = request(
                "GET",
                &format!("{path}{sep}token=seekrit-1&filter=seekrit-2"),
            );
            let r = with(r, header::AUTHORIZATION, "Bearer seekrit-3");
            let token = header::HeaderName::from_static("x-consul-token");
            send(&app, with(r, token, "seekrit-4")).await;
        }
        for (body, status) in [
            (r#"{"Node":"n","Address":"x","Token":"seekrit-5"}"#, 200),
            (r#"{"Node":"n","seekrit-6":1}"#, 400),
        ] {
            let path = "/v1/catalog/register?token=seekrit-7";
            assert_eq!(send_body(&app, "PUT", path, body).await.status, status);
        }
        for (query, status) in [
            ("flags=1", 200),
            ("flags=seekrit-8", 500),
            ("cas=1&acquire=seekrit-9", 400),
            ("acquire=seekrit-9", 500),
        ] {
            let path = format!("/v1/kv/a?token=seekrit-7&{query}");
            let a = send_body(&app, "PUT", &path, "seekrit-10").await;
            assert_eq!(a.status, status, "{query}");
        }
        tracing::trace!("the last line");
        drop(guard);
        let mut log = String::new();
        let mut file = &*file;
        file.rewind().unwrap();
        file.read_to_string(&mut log).unwrap();
        assert!(log.contains("the last line"));
        // Nor as a list of bytes.
        let bytes = format!("{:?}", b"seekrit");
        for form in ["seekrit", bytes.trim_matches(['[', ']'])] {
            assert!(!log.contains(form), "{log}");
        }
    });
}
