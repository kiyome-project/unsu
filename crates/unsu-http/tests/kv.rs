//! The KV reads (http-api.md §3.1, §4.5, §9.2, §9.3, §9.10).
#![allow(clippy::unwrap_used)] // test-only crate

mod common;

use std::time::Duration;

use axum::http::Uri;
use common::{Host, assert_answer, assert_steps, blocked, get, on_host, on_server, put, recorded};
use serde_json::json;

const AT_ONCE: Duration = Duration::from_millis(100);

/// The four writes of `kv` before its reads.
async fn with_keys(host: &Host) {
    for (key, flags, value) in [
        ("app/a", 42, "alpha"),
        ("app/b", 0, "beta"),
        ("app/sub/c", 0, "gamma"),
        ("app/empty", 0, ""),
    ] {
        put(&host.server, key, flags, value.as_bytes()).await;
    }
}

// req: API-001, API-002, API-004, KV-001
#[test]
fn recorded_kv_reads_match() {
    on_host("", async |host| {
        assert_steps(&host.app, "kv", &["get-missing"]).await;
        with_keys(&host).await;
        let steps = [
            "get-a",
            "get-raw",
            "get-empty",
            "get-recurse",
            "get-keys",
            "get-keys-separator",
            "get-keys-missing",
            "get-recurse-missing",
        ];
        assert_steps(&host.app, "kv", &steps).await;

        put(&host.server, "conv/k", 0, b"v").await;
        let steps = [
            "get",
            "get-missing",
            "stale-and-consistent",
            "index-invalid",
            "dc-unknown",
            "ns-param",
            "partition-param",
        ];
        assert_steps(&host.app, "conventions", &steps).await;
        let step = recorded("conventions", "wait-invalid").with("idx", "1");
        assert_answer(&host.app, &step).await;
    });
}

// req: API-004, KV-001
#[test]
fn keys_win_over_recurse_and_raw() {
    on_host("", async |host| {
        with_keys(&host).await;
        let body = async |query: &str| get(&host.app, &format!("/v1/kv/app/?{query}")).await.json();
        // http-api.md §9.10.
        let keys = json!(["app/a", "app/b", "app/empty", "app/sub/c"]);
        for query in ["keys&recurse", "keys&raw", "raw&recurse&keys"] {
            assert_eq!(body(query).await, keys, "{query}");
        }
        assert_eq!(body("raw&recurse").await, body("recurse").await);
        assert_eq!(body("recurse").await.as_array().unwrap().len(), 4);
        // §9.10: on when present, whatever the value.
        assert_eq!(body("keys=false").await, keys);
    });
}

// req: API-001, API-002, API-003, KV-001
#[test]
fn keys_of_an_empty_store_are_an_empty_list() {
    on_host("", async |host| {
        // `fixtures/api/server-agent/logs/f11-1.txt`.
        let a = get(&host.app, "/v1/kv/?keys").await;
        assert_eq!((a.status.as_u16(), a.text()), (200, "[]"));
        assert_eq!(a.header("content-type"), Some("application/json"));
        let a = get(&host.app, "/v1/kv/?recurse").await;
        assert_eq!((a.status.as_u16(), a.text()), (404, ""));
        // http-api.md §3.7.
        for query in ["", "?raw"] {
            let a = get(&host.app, &format!("/v1/kv/{query}")).await;
            assert_eq!((a.status.as_u16(), a.text()), (400, "Missing key name"));
            assert_eq!(a.header("x-consul-index"), None);
        }
        put(&host.server, "a", 0, b"v").await;
        let a = get(&host.app, "/v1/kv/?keys").await;
        assert_eq!(a.json(), json!(["a"]));
        assert_eq!(get(&host.app, "/v1/kv/?recurse").await.status, 200);
    });
}

// req: API-004, BQ-1, KV-001
#[test]
fn a_missing_key_can_be_watched() {
    on_host("", async |host| {
        put(&host.server, "other", 0, b"v").await;
        for query in ["", "raw", "recurse", "keys"] {
            let path = format!("/v1/kv/new-{query}?{query}");
            let a = get(&host.app, &path).await;
            assert_eq!((a.status.as_u16(), a.header("content-type")), (404, None));
            // http-api.md §3.1.
            let watch = format!("{path}&index={}&wait=30s", a.index());
            let read = blocked(&host.app, &watch, &host.server).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(!read.is_finished(), "{query}");
            put(&host.server, &format!("new-{query}"), 0, b"v").await;
            let woken = tokio::time::timeout(AT_ONCE, read).await.unwrap().unwrap();
            assert_eq!(woken.status, 200, "{query}");
            assert!(woken.index() > a.index(), "{query}");
        }
    });
}

// req: API-002, API-004, KV-001
#[test]
fn raw_keeps_every_byte() {
    on_host("", async |host| {
        let all: Vec<u8> = (0..=u8::MAX).collect();
        put(&host.server, "all", 0, &all).await;
        put(&host.server, "none", 0, b"").await;
        // http-api.md §9.2.
        for (key, value, kind) in [
            ("all", &*all, "text/plain; charset=utf-8"),
            ("none", b"", "application/json; charset=utf-8"),
        ] {
            let a = get(&host.app, &format!("/v1/kv/{key}?raw&pretty")).await;
            assert_eq!((a.status.as_u16(), &*a.body), (200, value), "{key}");
            assert_eq!(a.header("content-type"), Some(kind));
            assert_eq!(a.header("content-security-policy"), Some("sandbox"));
            assert_eq!(a.header("x-content-type-options"), Some("nosniff"));
        }
        let a = get(&host.app, "/v1/kv/all").await;
        assert_eq!(a.header("content-security-policy"), None);
    });
}

// req: API-005, KV-001
#[test]
fn kv_filter_is_ignored() {
    on_host("", async |host| {
        with_keys(&host).await;
        // rpc.md §9.16 j.
        for path in ["app/a?", "app/?recurse&", "app/?keys&"] {
            let with = get(&host.app, &format!("/v1/kv/{path}filter=Nope")).await;
            assert_eq!(with.status, 200, "{path}");
            let without = get(&host.app, &format!("/v1/kv/{path}")).await;
            assert_eq!(with.body, without.body, "{path}");
        }
    });
}

/// http-api.md §9.3, the second table: what follows `/v1/kv/`, and the key.
const KEYS: &[(&str, &str)] = &[
    ("a%2Fb", "a/b"),
    ("a%2fb", "a/b"),
    ("a%20b", "a b"),
    ("a+b", "a+b"),
    ("a%2Bb", "a+b"),
    ("a%252Fb", "a%2Fb"),
    ("a/", "a/"),
    ("a/b/", "a/b/"),
    ("a;b", "a;b"),
    ("a\"b", "a\"b"),
    ("a\\b", "a\\b"),
    ("a|b", "a|b"),
    ("a:b@c", "a:b@c"),
    ("a%23b", "a#b"),
    ("a%3Cb", "a<b"),
    ("a%3Eb", "a>b"),
    ("a%2F%2E%2E%2Fb", "b"),
    ("a%2F%2Fb", "a/b"),
    ("a%2F%2E%2Fb", "a/b"),
    ("%2E/a", "a"),
    ("a%2F%2F", "a/"),
    ("a/%2E%2E", "."),
    ("%2E", "."),
    ("..a", "..a"),
    ("a/..b", "a/..b"),
    ("...", "..."),
];

// req: API-003, KV-001
#[test]
fn kv_keys_follow_the_recording() {
    on_host("", async |host| {
        put(&host.server, "a", 0, b"a").await;
        for (_, key) in KEYS {
            put(&host.server, key, 0, key.as_bytes()).await;
        }
        for (sent, key) in KEYS {
            let a = get(&host.app, &format!("/v1/kv/{sent}?raw")).await;
            assert_eq!((a.status.as_u16(), a.text()), (200, *key), "{sent}");
        }
        // Not §9.3's answer, which takes a `#` as it is: `http::Uri` ends the path there. The
        // listener refuses such a request (ruling M5-Q16).
        assert_eq!(get(&host.app, "/v1/kv/a#b?raw").await.json()[0]["Key"], "a");
    });
    // Not §9.3's answers either, which takes these as they are: `http::Uri` refuses them, so such
    // a request never reaches the router.
    for sent in [&b"/v1/kv/a<b"[..], b"/v1/kv/a>b", b"/v1/kv/\xff"] {
        assert!(Uri::try_from(sent).is_err(), "{}", sent.escape_ascii());
    }
}

// req: API-003, KV-001
#[test]
fn refused_keys_are_named() {
    on_server("", async |app| {
        const SLASH: &str = "invalid key name, must not begin with '/'";
        const TRAVERSAL: &str = "invalid key name, path traversal is not allowed";
        // http-api.md §9.3.
        for (sent, want) in [
            ("%2F", SLASH),
            ("%2Fa", SLASH),
            ("%2F%2E%2E%2Fb", SLASH),
            ("%2E%2E", TRAVERSAL),
            ("%2E%2E/b", TRAVERSAL),
            ("a%2F%2E%2E%2F%2E%2E%2Fb", TRAVERSAL),
        ] {
            for query in ["", "?raw", "?recurse", "?keys"] {
                let a = get(&app, &format!("/v1/kv/{sent}{query}")).await;
                assert_eq!((a.status.as_u16(), a.text()), (500, want), "{sent}{query}");
                assert_eq!(a.header("x-consul-index"), None);
            }
        }
        // ruling: M5-Q16; http-api.md §9.3 stores the byte.
        let a = get(&app, "/v1/kv/%ff").await;
        let text = "The path must be valid UTF-8";
        assert_eq!((a.status.as_u16(), a.text()), (400, text));
    });
}

// req: API-004, ARC-6
#[test]
fn a_separator_has_a_limit() {
    on_server("", async |app| {
        // ruling: M5-Q40
        let keys = async |n| get(&app, &format!("/v1/kv/?keys&separator={}", "a".repeat(n))).await;
        assert_eq!(keys(512).await.text(), "[]");
        let a = keys(513).await;
        let text = "Invalid separator: it is longer than 512 bytes";
        assert_eq!((a.status.as_u16(), a.text()), (400, text));
    });
}
