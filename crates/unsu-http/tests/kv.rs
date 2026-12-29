//! The KV routes (http-api.md §3.1, §4.5, §9.2, §9.3, §9.10, §9.14, §9.18, §9.23, §9.24).
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::http::{HeaderValue, Uri, header};
use common::{
    Answer, Host, Three, assert_answer, assert_steps, blocked, create_session, cut, get, on_host,
    on_server, on_three, put, recorded, register, request, send, send_body, support, with_body,
};
use hyper::body::Frame;
use serde_json::{Value, json};
use support::wait_until;
use tokio::time::{Instant, sleep, timeout};
use unsu_server::REQUEST_TOO_LARGE;
use unsu_state::{KvRead as _, Table};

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
fn recorded_parameters_of_a_read_match() {
    on_host("", async |host| {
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

const SLASH: &str = "invalid key name, must not begin with '/'";
const TRAVERSAL: &str = "invalid key name, path traversal is not allowed";
/// The same for what is no key, and the text.
const REFUSED: &[(&str, &str)] = &[
    ("%2F", SLASH),
    ("%2Fa", SLASH),
    ("%2F%2E%2E%2Fb", SLASH),
    ("%2E%2E", TRAVERSAL),
    ("%2E%2E/b", TRAVERSAL),
    ("a%2F%2E%2E%2F%2E%2E%2Fb", TRAVERSAL),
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
        for (sent, want) in REFUSED {
            for query in ["", "?raw", "?recurse", "?keys"] {
                let a = get(&app, &format!("/v1/kv/{sent}{query}")).await;
                assert_eq!((a.status.as_u16(), a.text()), (500, *want), "{sent}{query}");
                assert_eq!(a.header("x-consul-index"), None);
            }
        }
        // ruling: M5-Q16; http-api.md §9.3 stores the byte.
        let a = get(&app, "/v1/kv/%ff").await;
        let text = "The path must be valid UTF-8";
        assert_eq!((a.status.as_u16(), a.text()), (400, text));
    });
}

// req: API-003, KV-001
#[test]
fn the_requests_of_the_recorded_keys_are_answered_as_recorded() {
    let all = include_str!("../../../fixtures/cli/more/f8-keys.txt");
    on_host("", async |host| {
        let mut asked = 0;
        for line in all.lines() {
            let Some((request, answer)) = line.split_once(" -> ") else {
                continue;
            };
            let mut words = request.split(' ');
            let (method, path) = (words.next().unwrap(), words.next().unwrap());
            let got = outcome(&send_body(&host.app, method, path, "v").await);
            let (status, text) = answer.split_once(' ').unwrap_or((answer, ""));
            assert_eq!(got.0.to_string(), status, "{line}");
            // A 200 of a `GET` is shown as its entry, and what a 307 says is no matter of a key.
            if !(status == "200" && method == "GET" || status == "307") {
                assert_eq!(got.1.trim_end(), text, "{line}");
            }
            asked += 1;
        }
        assert_eq!(asked, 101);
        assert_eq!(stored(&host).0, [""; 0]);
    });
}

// req: API-003, KV-001, ARC-6
#[test]
fn a_stored_key_with_a_blank_at_its_end_can_be_reached() {
    on_host("", async |host| {
        // As an older log or a snapshot has them: the rule is that of the route alone.
        for key in [" lead", "trail ", "a"] {
            put(&host.server, key, 0, b"v").await;
        }
        let blank = "invalid key name, leading/trailing spaces are not allowed";
        for sent in ["%20lead", "trail%20", "%20", "a%2F..%2F%20b", "a%2F%20"] {
            let before = stored(&host);
            for (method, query) in [("GET", ""), ("GET", "?raw"), ("PUT", ""), ("DELETE", "")] {
                let got = write(&host.app, method, &format!("{sent}{query}")).await;
                assert_eq!(got, refused(500, blank), "{method} {sent}{query}");
            }
            assert_eq!(stored(&host), before);
        }
        // With a prefix they are read and deleted.
        let all = get(&host.app, "/v1/kv/?keys").await.json();
        assert_eq!(all, json!([" lead", "a", "trail "]));
        assert_eq!(
            get(&host.app, "/v1/kv/%20lead?keys").await.json(),
            json!([" lead"])
        );
        let a = get(&host.app, "/v1/kv/trail%20?recurse").await.json();
        assert_eq!(
            (&a[0]["Key"], &a[0]["Value"]),
            (&json!("trail "), &json!("dg=="))
        );
        for sent in ["%20lead", "trail%20"] {
            let got = write(&host.app, "DELETE", &format!("{sent}?recurse")).await;
            assert_eq!(got, done(true), "{sent}");
        }
        assert_eq!(stored(&host).0, ["a"]);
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

/// Sends `method` to `/v1/kv/` and `path` with the value `v`; gives the status and the text of the
/// answer.
async fn write(app: &Router, method: &str, path: &str) -> (u16, String) {
    outcome(&send_body(app, method, &format!("/v1/kv/{path}"), "v").await)
}

fn outcome(a: &Answer) -> (u16, String) {
    (a.status.as_u16(), a.text().to_owned())
}

/// A 200 with this JSON.
fn done(answer: bool) -> (u16, String) {
    (200, answer.to_string())
}

fn refused(status: u16, text: &str) -> (u16, String) {
    (status, text.to_owned())
}

/// The keys in the store, and the index of their table.
fn stored(host: &Host) -> (Vec<String>, u64) {
    let state = host.server.reader().snapshot();
    (state.kv_keys("", "").0, state.table_index(Table::Kvs))
}

/// The one entry at `key`.
async fn entry(app: &Router, key: &str) -> Value {
    get(app, &format!("/v1/kv/{key}")).await.json()[0].take()
}

async fn with_client(host: &Host) {
    let check =
        json!({ "CheckID": "serfHealth", "Name": "Serf Health Status", "Status": "passing" });
    let node = json!({ "Node": "client-1", "Address": "192.0.2.51", "Check": check });
    register(&host.server, node).await;
}

// req: API-001
#[test]
fn a_key_takes_no_post() {
    on_host("", async |host| {
        assert_steps(&host.app, "conventions", &["method-post-on-kv"]).await;
        for method in ["POST", "OPTIONS"] {
            let a = send(&host.app, request(method, "/v1/kv/a")).await;
            // http-api.md §3.5
            assert_eq!(a.header("allow"), Some("OPTIONS,GET,PUT,DELETE"));
        }
    });
}

// req: API-003, KV-001
#[test]
fn unreadable_parameters_write_nothing() {
    on_host("", async |host| {
        put(&host.server, "a", 0, b"a").await;
        let before = stored(&host);
        let syntax = |v| format!("strconv.ParseUint: parsing \"{v}\": invalid syntax");
        let range = |v| {
            refused(
                500,
                &format!("strconv.ParseUint: parsing \"{v}\": value out of range"),
            )
        };
        let conflict = |q| refused(400, &format!("Conflicting flags: {q}\n"));
        let mut cases = Vec::new();
        // http-api.md §9.10
        for (sent, shown) in [("", ""), ("=", ""), ("=abc", "abc"), ("=-1", "-1")] {
            for method in ["PUT", "DELETE"] {
                cases.push((method, format!("a?cas{sent}"), refused(500, &syntax(shown))));
            }
            cases.push((
                "PUT",
                format!("a?flags{sent}"),
                refused(500, &syntax(shown)),
            ));
        }
        let over = "18446744073709551616";
        let key = refused(400, "Missing key name");
        let session = refused(500, "raft apply failed: missing session");
        for (method, path, want) in [
            ("PUT", "a?flags=18446744073709551616", range(over)),
            ("PUT", "a?cas=18446744073709551616", range(over)),
            ("PUT", "a?acquire=", session.clone()),
            ("PUT", "a?release=", session.clone()),
            ("PUT", "new?release", session),
            ("PUT", "a?acquire=&release=", conflict("acquire=&release=")),
            // ruling: M5-Q58
            ("PUT", "a?cas=1&acquire=x", conflict("acquire=x&cas=1")),
            (
                "PUT",
                "a?release=y&acquire=x",
                conflict("acquire=x&release=y"),
            ),
            ("PUT", "a?release=y&cas=1", conflict("cas=1&release=y")),
            (
                "PUT",
                "a?flags=abc&cas=1&acquire=%26+%0A&dc=b&dc=a",
                conflict("acquire=%26+%0A&cas=1&dc=b&dc=a&flags=abc"),
            ),
            (
                "PUT",
                "a?cas=1&acquire=x&foo=a%20b%26c%2Fd%2B",
                conflict("acquire=x&cas=1&foo=a+b%26c%2Fd%2B"),
            ),
            // unsu leaves the token out (SEC-004).
            (
                "PUT",
                "a?token=t&cas=1&acquire=x",
                conflict("acquire=x&cas=1"),
            ),
            ("DELETE", "a?recurse&cas=1", conflict("cas=1&recurse=")),
            ("DELETE", "?recurse&cas=1", conflict("cas=1&recurse=")),
            ("PUT", "a?dc=%zz", refused(500, "")),
            ("PUT", "a?a;b", refused(500, "")),
            ("DELETE", "a?dc=%zz", refused(500, "")),
            ("DELETE", "a?a;b", refused(500, "")),
            ("PUT", "a?dc=nope", refused(500, "No path to datacenter")),
            ("DELETE", "a?dc=nope", refused(500, "No path to datacenter")),
            ("PUT", "", key.clone()),
            ("PUT", "?recurse", key.clone()),
            ("DELETE", "", key),
        ] {
            cases.push((method, path.to_owned(), want));
        }
        for (method, path, want) in cases {
            assert_eq!(
                write(&host.app, method, &path).await,
                want,
                "{method} {path}"
            );
            assert_eq!(stored(&host), before, "{method} {path}");
        }
        // The first one counts.
        for path in ["a?flags=1&flags=x", "new?cas=0&cas=x"] {
            assert_eq!(write(&host.app, "PUT", path).await, done(true), "{path}");
        }
        assert_eq!(write(&host.app, "DELETE", "a?cas=0").await, done(false));
        // http-api.md §4.5, `w20`
        for path in ["none?cas=5", "none?cas=0"] {
            assert_eq!(write(&host.app, "DELETE", path).await, done(true), "{path}");
        }
    });
}

// req: API-003, KV-001
#[test]
fn recurse_is_a_flag() {
    on_host("", async |host| {
        for key in ["a", "a/b", "ab", "b"] {
            put(&host.server, key, 0, b"v").await;
        }
        // http-api.md §9.10
        for (path, left) in [("a?recurse=no", &["b"][..]), ("?recurse", &[])] {
            assert_eq!(write(&host.app, "DELETE", path).await, done(true));
            assert_eq!(stored(&host).0, left, "{path}");
        }
        // Not for a `PUT`.
        assert_eq!(write(&host.app, "PUT", "a?recurse").await, done(true));
        assert_eq!(stored(&host).0, ["a"]);
    });
}

// req: API-003, API-004, KV-001
#[test]
fn kv_writes_check_the_parameters_of_reads() {
    const STALE: &str = "Cannot specify ?stale with ?consistent, conflicting semantics.";
    on_host("", async |host| {
        put(&host.server, "a", 0, b"a").await;
        let before = stored(&host);
        let enterprise = |key, feature| {
            format!(
                "Invalid query parameter: \"{key}\" - {feature} are a Consul Enterprise feature"
            )
        };
        for (method, key) in [("PUT", "new"), ("DELETE", "a")] {
            // http-api.md §9.18
            for (query, text) in [
                ("index=abc", "Invalid index"),
                ("wait=abc", "Invalid wait time"),
                ("stale&consistent", STALE),
                ("max_stale=1s&consistent", STALE),
                ("max_stale=abc", "Invalid max_stale value \"abc\""),
                ("ns=x", &enterprise("ns", "Namespaces")),
                ("partition=x", &enterprise("partition", "Partitions")),
            ] {
                let got = write(&host.app, method, &format!("{key}?{query}")).await;
                assert_eq!(got, refused(400, text), "{method} {query}");
            }
            let mut r = request(method, &format!("/v1/kv/{key}"));
            let value = HeaderValue::from_static("max-age=abc");
            r.headers_mut().insert(header::CACHE_CONTROL, value);
            let got = outcome(&send(&host.app, r).await);
            assert_eq!(
                got,
                refused(400, "Invalid Cache-Control header."),
                "{method}"
            );
        }
        assert_eq!(stored(&host), before);
        for query in [
            "raw",
            "keys",
            "ns=&partition=",
            "near=x&cached",
            "index=9999999&wait=10s",
            "consistent",
            "stale&max_stale=1ns",
        ] {
            for (method, status) in [("PUT", 200), ("DELETE", 404)] {
                let start = Instant::now();
                let got = write(&host.app, method, &format!("k?{query}")).await;
                assert_eq!(got, done(true), "{method} {query}");
                assert!(start.elapsed() < Duration::from_secs(1), "{query}");
                assert_eq!(get(&host.app, "/v1/kv/k").await.status, status, "{query}");
            }
        }
    });
}

/// A body that does not say how long it is.
struct Chunked(Option<Bytes>);

impl HttpBody for Chunked {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.0.take().map(|piece| Ok(Frame::data(piece))))
    }
}

// req: API-003, API-008, KV-001
#[test]
fn kv_sizes() {
    const MAX: usize = 524_288;
    on_host("", async |host| {
        let value = support::random(1, MAX + 1);
        let sent = |len: usize| Bytes::copy_from_slice(&value[..len]);
        let chunked = |len| Body::new(Chunked(Some(sent(len))));
        for (key, body) in [("a", Body::from(sent(MAX))), ("b", chunked(MAX))] {
            let path = format!("/v1/kv/{key}");
            let a = send_body(&host.app, "PUT", &path, body).await;
            assert_eq!(outcome(&a), done(true), "{key}");
            let a = get(&host.app, &format!("{path}?raw")).await;
            assert!(a.body == value[..MAX], "{key}");
        }
        let before = stored(&host);
        // http-api.md §9.14
        for (body, text) in [
            (
                Body::from(sent(MAX + 1)),
                "Request body(524289 bytes) too large, max size: 524288 bytes. See \
                 https://developer.hashicorp.com/docs/agent/config/config-files#kv_max_value_size.",
            ),
            (
                chunked(MAX + 1),
                "Request body too large. Max allowed is 524288 bytes.",
            ),
        ] {
            let a = send_body(&host.app, "PUT", "/v1/kv/c", body).await;
            assert_eq!(outcome(&a), refused(413, text));
            assert_eq!(a.header("connection"), Some("close"));
            assert_eq!(a.header("x-consul-default-acl-policy"), Some("allow"));
        }
        assert_eq!(stored(&host), before);
    });
}

// req: API-003, KV-001
#[test]
fn locks_with_flags() {
    on_host("", async |host| {
        with_client(&host).await;
        let s1 = create_session(&host.server, "client-1").await;
        let s2 = create_session(&host.server, "client-1").await;
        let (s1, s2) = (s1.as_str(), s2.as_str());
        let mut before = Value::Null;
        // http-api.md §9.24: the query, the answer, and the key's flags, `LockIndex` and holder.
        for (i, (query, answer, flags, lock_index, holder)) in [
            (format!("acquire={s1}&flags=5"), true, 5, 1, Some(s1)),
            (format!("acquire={s1}&flags=6"), true, 6, 1, Some(s1)),
            (format!("acquire={s1}"), true, 0, 1, Some(s1)),
            (format!("acquire={s2}&flags=7"), false, 0, 1, Some(s1)),
            ("flags=8".into(), true, 8, 0, Some(s1)),
            (String::new(), true, 0, 0, Some(s1)),
            (format!("release={s2}&flags=9"), false, 0, 0, Some(s1)),
            (format!("release={s1}&flags=9"), true, 9, 0, None),
            (format!("release={s1}"), false, 9, 0, None),
        ]
        .into_iter()
        .enumerate()
        {
            let value = format!("{i}");
            let path = format!("/v1/kv/l?{query}");
            let a = send_body(&host.app, "PUT", &path, value.clone()).await;
            assert_eq!(outcome(&a), done(answer), "{i}");
            let l = entry(&host.app, "l").await;
            assert_eq!(l["Flags"], flags, "{i}");
            assert_eq!(l["LockIndex"], lock_index, "{i}");
            assert_eq!(l.get("Session").and_then(Value::as_str), holder, "{i}");
            if answer {
                let raw = get(&host.app, "/v1/kv/l?raw").await;
                assert_eq!(raw.text(), value, "{i}");
            } else {
                assert_eq!(l, before, "{i}");
            }
            before = l;
        }
        let missing = write(&host.app, "PUT", &format!("none?release={s1}")).await;
        assert_eq!(missing, done(false));
        let unknown = write(&host.app, "PUT", "none?acquire=x").await;
        let text = "raft apply failed: invalid session \"x\"";
        assert_eq!(unknown, refused(500, text));
        assert_eq!(stored(&host).0, ["l"]);
    });
}

// req: API-002, KV-001
#[test]
fn empty_values() {
    on_host("", async |host| {
        // http-api.md §4.5; `kv`, step `get-empty`
        let a = send(&host.app, request("PUT", "/v1/kv/a")).await;
        assert_eq!(outcome(&a), done(true));
        assert_eq!(entry(&host.app, "a").await["Value"], Value::Null);
        let all: Vec<u8> = (0..=u8::MAX).collect();
        for value in [&*all, b"", b"\0"] {
            let a = send_body(&host.app, "PUT", "/v1/kv/a", value.to_vec()).await;
            assert_eq!(outcome(&a), done(true));
            assert_eq!(get(&host.app, "/v1/kv/a?raw").await.body, value);
        }
    });
}

// req: API-003, KV-001
#[test]
fn kv_writes_reach_the_key_of_the_read() {
    on_host("", async |host| {
        for (sent, key) in KEYS {
            assert_eq!(write(&host.app, "PUT", sent).await, done(true), "{sent}");
            assert_eq!(stored(&host).0, [*key], "{sent}");
            assert_eq!(entry(&host.app, sent).await["Key"], *key, "{sent}");
            assert_eq!(write(&host.app, "DELETE", sent).await, done(true), "{sent}");
            assert_eq!(stored(&host).0, [""; 0], "{sent}");
        }
        put(&host.server, "b", 0, b"b").await;
        let before = stored(&host);
        for method in ["PUT", "DELETE"] {
            for (sent, text) in REFUSED {
                let got = write(&host.app, method, sent).await;
                assert_eq!(got, refused(500, text), "{method} {sent}");
            }
            // ruling: M5-Q16
            let got = write(&host.app, method, "%ff").await;
            assert_eq!(got, refused(400, "The path must be valid UTF-8"));
        }
        assert_eq!(stored(&host), before);
    });
}

// req: API-003, KV-001, WIRE-004
#[test]
fn large_values_between_servers() {
    on_three("limits {\n  kv_max_value_size = 8000000\n}\n", async |t| {
        for (host, key) in [(&t.follower, "f"), (&t.leader, "l")] {
            let put = async |len: usize| {
                let value = support::random(1, len);
                outcome(&send_body(&host.app, "PUT", &format!("/v1/kv/{key}"), value).await)
            };
            // ruling: M5-Q50
            assert_eq!(
                put(5_000_000).await,
                refused(413, REQUEST_TOO_LARGE),
                "{key}"
            );
            assert_eq!(get(&host.app, &format!("/v1/kv/{key}")).await.status, 404);
            assert_eq!(put(3_000_000).await, done(true), "{key}");
        }
    });
}

// req: SEC-010
#[test]
fn a_cross_site_write_changes_nothing() {
    on_host("", async |host| {
        put(&host.server, "old", 0, b"v").await;
        let before = stored(&host);
        for (method, path) in [("PUT", "/v1/kv/new"), ("DELETE", "/v1/kv/old")] {
            for (name, value) in [
                ("origin", "https://evil.example"),
                ("origin", "null"),
                ("sec-fetch-site", "cross-site"),
            ] {
                let mut r = with_body(request(method, path), "v");
                r.headers_mut()
                    .insert(name, HeaderValue::from_static(value));
                let a = send(&host.app, r).await;
                assert_eq!(a.status, 403, "{method} {name}: {value}");
                assert_eq!(stored(&host), before, "{method} {name}: {value}");
            }
        }
        assert_eq!(write(&host.app, "PUT", "new").await, done(true));
        assert_eq!(write(&host.app, "DELETE", "old").await, done(true));
        assert_eq!(stored(&host).0, ["new"]);
    });
}

/// How the leadership moves in [`cas_while_the_leader_changes`].
#[derive(Clone, Copy)]
enum Change {
    /// The leader is cut off from everybody, the host of the API included.
    CutOff,
    HandsOver,
}

/// Creates 20 keys through a follower, one every 5 ms, while the leader changes: `at` after the
/// first. None may say that its key was there.
fn cas_while_the_leader_changes(change: Change, at: Duration) {
    on_three("", async move |t| {
        let [leader, others @ ..] = t.numbers;
        // The session to the leader is open.
        assert_eq!(write(&t.follower.app, "PUT", "first").await, done(true));
        let writes: Vec<_> = (0..20)
            .map(|i| {
                let app = t.follower.app.clone();
                tokio::spawn(async move {
                    sleep(Duration::from_millis(5 * i)).await;
                    write(&app, "PUT", &format!("k{i}?cas=0")).await
                })
            })
            .collect();
        sleep(at).await;
        match change {
            Change::CutOff => {
                support::isolate(leader, &others);
                turmoil::partition("test", support::host(leader));
            }
            Change::HandsOver => support::transfer_leader(leader).await.unwrap(),
        }
        let mut written = Vec::new();
        for (i, answer) in writes.into_iter().enumerate() {
            let (status, text) = answer.await.unwrap();
            // http-api.md §4.5: `false` would mean that the write was sent twice.
            assert!(status == 500 || text == "true", "k{i}: {status} {text}");
            if status == 200 {
                written.push(format!("k{i}"));
            }
        }
        // One of the two leads, and both know.
        t.cluster.wait_leader(&others).await.unwrap();
        if let Change::CutOff = change {
            support::heal(leader, &others);
            turmoil::repair("test", support::host(leader));
        }
        let data = t.cluster.converged(&t.numbers).await.unwrap();
        for key in &written {
            assert!(data.kv_get(key).0.is_some(), "{key}");
        }
        // Else nothing was in flight, or nothing went on.
        assert_ne!(written, [""; 0]);
        if let Change::CutOff = change {
            assert!(written.len() < 20);
        }
    });
}

// req: KV-001, WIRE-004, ARC-7
#[test]
fn a_leader_change_never_doubles_a_write() {
    // A write takes some 5 ms, so one is under way at the change: at each of its steps in turn.
    for ms in 50..55 {
        for change in [Change::CutOff, Change::HandsOver] {
            cas_while_the_leader_changes(change, Duration::from_millis(ms));
        }
    }
}

// req: KV-001, ARC-6
#[test]
fn a_client_that_leaves_does_not_undo_its_write() {
    on_three("", async |t| {
        // The session to the leader is open.
        assert_eq!(write(&t.follower.app, "PUT", "first").await, done(true));
        let answer = write(&t.follower.app, "PUT", "a");
        let answer = timeout(Duration::from_millis(1), answer).await;
        assert!(answer.is_err(), "{answer:?}");
        // rulings: M4c-Q109, M5-Q48
        for host in [&t.leader, &t.follower] {
            wait_until("the key", || stored(host).0 == ["a", "first"])
                .await
                .unwrap();
            wait_until("the write to end", || host.server.detached_writes() == 0)
                .await
                .unwrap();
        }
    });
}

// req: API-003, KV-001, ARC-6
#[test]
fn a_cut_body_writes_nothing() {
    on_host("", async |host| {
        let before = stored(&host);
        let a = send_body(&host.app, "PUT", "/v1/kv/a", cut("alpha")).await;
        // http-api.md §9.23
        assert_eq!(outcome(&a), refused(500, "unexpected EOF"));
        assert_eq!(host.server.client_writes(), 0);
        assert_eq!(stored(&host), before);
    });
}

// req: API-003, KV-001
#[test]
fn writes_without_a_leader() {
    on_three("", async |t| {
        let Three {
            cluster,
            leader,
            follower,
            numbers,
        } = t;
        drop(leader);
        let gone = [numbers[0], numbers[2]];
        for i in gone {
            cluster.crash(i);
        }
        let metrics = follower.server.metrics();
        wait_until("no leader", || metrics.borrow().current_leader.is_none())
            .await
            .unwrap();
        for method in ["PUT", "DELETE"] {
            let start = Instant::now();
            let got = write(&follower.app, method, "a").await;
            assert_eq!(got, refused(500, "No cluster leader"), "{method}");
            // rpc.md §9.3: `performance.rpc_hold_timeout`, 7 s.
            let took = start.elapsed();
            let hold = Duration::from_secs(7)..Duration::from_millis(7_100);
            assert!(hold.contains(&took), "{took:?}");
        }
        for i in gone {
            cluster.restart(i);
        }
        cluster.started().await.unwrap();
        cluster.wait_leader(&numbers).await.unwrap();
        // The next one goes through, and nothing of the first is left.
        assert_eq!(write(&follower.app, "PUT", "b").await, done(true));
        let data = cluster.converged(&numbers).await.unwrap();
        assert_eq!(data.kv_keys("", "").0, ["b"]);
    });
}
