//! The routes of `/v1/snapshot` (http-api.md §7.5, §9.26). On sockets they are in `serve.rs`.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, HttpBody as _};
use axum::http::{HeaderValue, header};
use common::support::capture::Logs;
use common::support::{archive_with, members, random, tar_gz};
use common::{
    Answer, Host, assert_steps, cut, get, on_host, on_three, put, register, request, send,
    send_body, with_body,
};
use http_body_util::{BodyExt as _, Full};
use kiyome_snapshot::read_archive;
use serde_json::json;
use tokio::time::Instant;
use tower::ServiceExt as _;
use unsu_state::Data;

const PATH: &str = "/v1/snapshot";

/// The headers of a read (http-api.md §3.1).
const INDEX: [&str; 4] = [
    "x-consul-index",
    "x-consul-knownleader",
    "x-consul-lastcontact",
    "x-consul-query-backend",
];

fn data(host: &Host) -> Data {
    (**host.server.reader().snapshot()).clone()
}

/// The status and the text of a restore.
async fn restore(app: &Router, query: &str, body: impl Into<Body>) -> (u16, String) {
    let a = send_body(app, "PUT", &format!("{PATH}{query}"), body).await;
    let kind = if a.status == 200 {
        "application/octet-stream"
    } else {
        "text/plain; charset=utf-8"
    };
    assert_eq!(a.header("content-type"), Some(kind));
    assert!(INDEX.iter().all(|name| a.header(name).is_none()));
    (a.status.as_u16(), a.text().to_owned())
}

/// The names of the nodes.
async fn nodes(app: &Router) -> Vec<String> {
    let nodes = get(app, "/v1/catalog/nodes").await.json();
    let nodes = nodes.as_array().unwrap().iter();
    nodes.map(|n| n["Node"].as_str().unwrap().into()).collect()
}

/// `sent` and no end.
fn silent(sent: impl Into<Bytes>) -> Body {
    Body::new(Full::new(sent.into()).with_trailers(std::future::pending()))
}

fn refused(text: &str) -> (u16, String) {
    (500, text.to_owned())
}

/// A whole archive.
fn assert_saved(a: &Answer) {
    assert_eq!(a.status, 200, "{:?}", a.body);
    assert_eq!(a.header("content-type"), Some("application/x-gzip"));
    assert_eq!(a.header("x-consul-query-backend"), Some("blocking-query"));
    for name in [
        "x-consul-effective-consistency",
        "content-encoding",
        "content-length",
    ] {
        assert_eq!(a.header(name), None, "{name}");
    }
    let archive = read_archive(&a.body[..]).unwrap();
    assert_eq!(archive.meta.index, a.index());
}

// req: API-001, API-008, SNAP-001, SNAP-002
#[test]
fn a_save() {
    on_three("", async |t| {
        let (leader, follower) = (&t.leader.app, &t.follower.app);
        put(&t.leader.server, "a", 0, &random(1, 200 << 10)).await;
        t.converged().await;
        // http-api.md §7.5
        let whole = get(leader, PATH).await;
        assert_saved(&whole);
        assert_eq!(whole.header("x-consul-knownleader"), Some("true"));
        assert_eq!(whole.header("x-consul-lastcontact"), Some("0"));
        assert_eq!(whole.index(), t.leader.server.reader().snapshot().index());

        // http-api.md §9.26; ruling: M5-Q81
        for query in [
            "ns=x",
            "partition=x",
            "index=abc",
            "wait=abc",
            "max_stale=abc",
            "consistent",
            "pretty",
            "dc=unsu-ref",
        ] {
            for app in [leader, follower] {
                let mut r = request("GET", &format!("{PATH}?{query}"));
                let abc = HeaderValue::from_static("max-age=abc");
                r.headers_mut().insert(header::CACHE_CONTROL, abc);
                // ruling: M5-Q32
                let gzip = HeaderValue::from_static("gzip");
                r.headers_mut().insert(header::ACCEPT_ENCODING, gzip);
                let a = send(app, r).await;
                assert_saved(&a);
                // Also from the leader where a follower was asked.
                assert_eq!(a.header("x-consul-lastcontact"), Some("0"), "{query}");
                assert!(a.body == whole.body, "{query}");
            }
        }

        // The follower's own, without the leader (rpc.md §9.11).
        let leads = t.numbers[0];
        for query in ["?stale", "?stale=false&consistent"] {
            let before = t.cluster.accepted(leads).len();
            let a = get(follower, &format!("{PATH}{query}")).await;
            assert_saved(&a);
            assert_eq!(a.header("x-consul-knownleader"), Some("true"));
            let _: u64 = a.header("x-consul-lastcontact").unwrap().parse().unwrap();
            let relayed = |(_, byte): &(_, u8)| *byte == 0x56;
            assert!(!t.cluster.accepted(leads)[before..].iter().any(relayed));
        }

        let steps = ["save-dc-unknown", "save-post", "save-delete"];
        assert_steps(leader, "snapshot", &steps).await;
        for app in [leader, follower] {
            let a = get(app, &format!("{PATH}?dc=nope")).await;
            assert!(INDEX.iter().all(|name| a.header(name).is_none()));
        }
        let a = send(leader, request("POST", PATH)).await;
        assert_eq!(a.header("allow"), Some("OPTIONS,GET,PUT"));

        // What a server takes back passes `check_user`.
        assert_eq!(restore(leader, "", whole.body).await, (200, String::new()));
    });
}

// req: API-001, SNAP-001, SNAP-002
#[test]
fn a_broken_save_breaks_the_body() {
    // ruling: M5-Q77. That a body which ends so has no last chunk is a test of `serve`.
    on_three("limits {\n  rpc_client_timeout = \"5s\"\n}\n", async |t| {
        // More than what waits for a reader.
        for i in 0..4 {
            let value = random(i, 500 << 10);
            put(&t.leader.server, &format!("a{i}"), 0, &value).await;
        }
        t.converged().await;
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());
        for (done, app) in [&t.leader.app, &t.follower.app].into_iter().enumerate() {
            let res = app.clone().oneshot(request("GET", PATH)).await.unwrap();
            assert_eq!(res.status(), 200);
            let mut body = res.into_body();
            assert_eq!(body.size_hint().exact(), None);
            assert!(body.frame().await.unwrap().is_ok());
            // The client reads nothing for longer than `limits.rpc_client_timeout`.
            tokio::time::sleep(Duration::from_secs(6)).await;
            let end = body.collect().await;
            assert!(end.is_err());
            let why = "a save broke off: \"the peer read nothing within the timeout\"";
            assert_eq!(logs.count(tracing::Level::DEBUG, why), done + 1);
            // The next one can start.
            assert_saved(&get(app, PATH).await);
        }
    });
}

// req: API-001, SNAP-001
#[test]
fn a_restore_replaces_the_state() {
    on_three("", async |t| {
        for host in [&t.leader, &t.follower] {
            let app = &host.app;
            let node = |name: &str| json!({ "Node": name, "Address": "192.0.2.1" });
            register(&t.leader.server, node("ext-1")).await;
            let archive = get(app, PATH).await.body;
            for query in [
                "",
                // http-api.md §9.26; ruling: M5-Q81
                "?ns=x&partition=x&index=abc&max_stale=1s&consistent&cached&dc=unsu-ref",
            ] {
                register(&t.leader.server, node("ext-2")).await;
                assert_eq!(nodes(app).await, ["ext-1", "ext-2"]);
                let done = restore(app, query, archive.clone()).await;
                assert_eq!(done, (200, String::new()));
                assert_eq!(nodes(app).await, ["ext-1"]);
            }
        }
    });
}

// req: KV-001, SNAP-001
#[test]
fn keys_that_the_routes_refuse_are_restored() {
    on_host("", async |host| {
        for key in [" lead", "trail "] {
            put(&host.server, key, 0, b"v").await;
        }
        let archive = get(&host.app, PATH).await.body;
        let deleted = send(&host.app, request("DELETE", "/v1/kv/?recurse")).await;
        assert_eq!((deleted.status.as_u16(), deleted.text()), (200, "true"));
        assert_eq!(restore(&host.app, "", archive).await, (200, String::new()));
        let keys = get(&host.app, "/v1/kv/?keys").await.json();
        assert_eq!(keys, json!([" lead", "trail "]));
    });
}

// req: API-001, SNAP-001
#[test]
fn a_refused_restore_changes_nothing() {
    on_three("", async |t| {
        put(&t.leader.server, "old", 0, b"v").await;
        t.converged().await;
        let before = data(&t.leader);
        let archive = archive_with(50, &[("new".into(), b"vvvv".to_vec())]);
        // One byte of the value.
        let mut files = members(&archive);
        let state = &mut files.iter_mut().find(|f| f.0 == "state.bin").unwrap().1;
        let at = state.windows(4).position(|w| w == b"vvvv").unwrap();
        state[at] = b'w';
        let files: Vec<_> = files.iter().map(|(n, d)| (&**n, b'0', &**d)).collect();
        let changed = tar_gz(&files);

        for host in [&t.leader, &t.follower] {
            assert_steps(&host.app, "snapshot", &["restore-garbage", "restore-empty"]).await;
            let good = || Body::from(archive.clone());
            // http-api.md §9.26, rpc.md §9.17 r; rulings: M5-Q48, Q80
            for (query, body, text) in [
                ("?stale", good(), "stale not allowed for restore"),
                ("?stale=false", good(), "stale not allowed for restore"),
                ("?stale&consistent", good(), "stale not allowed for restore"),
                ("?dc=nope", good(), "No path to datacenter"),
                (
                    "",
                    Body::from(vec![b'x'; 10]),
                    "failed to decompress snapshot: gzip: invalid header",
                ),
                (
                    "",
                    Body::from(changed.clone()),
                    "failed to read snapshot file: failed checking integrity of snapshot: \
                     hash check failed for \"state.bin\"",
                ),
                ("", cut(archive.clone()), "unexpected EOF"),
            ] {
                assert_eq!(
                    restore(&host.app, query, body).await,
                    refused(text),
                    "{query}"
                );
            }
            t.converged().await;
            assert!(data(&t.leader) == before && data(&t.follower) == before);
        }
    });
}

// req: API-001, SNAP-001, ARC-6
#[test]
fn a_restore_over_a_limit() {
    let hcl = "limits {\n  restore_max_bytes = 1048576\n  restore_max_elements = 10\n}\n";
    on_host(hcl, async |host| {
        let before = data(&host);
        // ruling: M4c-Q15: 3 MiB more than the key. unsu texts, ruling: M5-Q80
        let long = random(2, (4 << 20) + 1);
        let keys: Vec<_> = (0..20).map(|i| (format!("k{i}"), b"v".to_vec())).collect();
        for (body, text) in [
            (
                silent(long),
                "snapshot archive is larger than the limit of 4194304 bytes \
                 (limits.restore_max_bytes)",
            ),
            (
                archive_with(50, &keys).into(),
                "snapshot needs more than 10 decoded elements (limits.restore_max_elements)",
            ),
        ] {
            assert_eq!(restore(&host.app, "", body).await, refused(text));
            assert_eq!(data(&host), before);
        }
    });
}

// req: API-001, SNAP-001, ARC-6
#[test]
fn a_put_that_is_silent_for_60_s_ends() {
    on_three("", async |t| {
        let app = t.leader.app.clone();
        let before = data(&t.leader);
        let archive = archive_with(50, &[("new".into(), b"v".to_vec())]);
        let start = Instant::now();
        let stalled = tokio::spawn({
            let (app, body) = (app.clone(), silent(archive.clone()));
            async move { restore(&app, "", body).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        // One at a time on a server.
        let second = restore(&app, "", archive.clone()).await;
        assert_eq!(second, refused("a snapshot restore is already running"));
        let save = get(&app, PATH).await;
        assert_eq!(save.text(), "a snapshot save is already running");
        assert_eq!(save.status, 500);
        // rulings: M5-Q79, Q80; unsu text
        let text = "no archive byte within the client timeout";
        assert_eq!(stalled.await.unwrap(), refused(text));
        let took = start.elapsed();
        let limit = Duration::from_secs(60);
        assert!(
            took >= limit && took < limit + Duration::from_secs(1),
            "{took:?}"
        );
        assert_eq!(data(&t.leader), before);
        assert_eq!(restore(&app, "", archive).await.0, 200);
    });
}

// req: SEC-005, SEC-010, API-008
#[test]
fn who_may_restore() {
    let hcl = "http_config {\n  allow_write_http_from = [\"10.0.0.0/8\"]\n}\n";
    for (hcl, text) in [
        (hcl, "Access is restricted"),
        ("", "Origin is not this server"),
    ] {
        on_host(hcl, async move |host| {
            let before = data(&host);
            let archive = archive_with(50, &[("new".into(), b"v".to_vec())]);
            let mut r = with_body(request("PUT", PATH), archive);
            // ruling: M5-Q42
            let page = HeaderValue::from_static("http://evil.example");
            if text.starts_with("Origin") {
                r.headers_mut().insert(header::ORIGIN, page);
            }
            let a = send(&host.app, r).await;
            assert_eq!(a.status, 403);
            assert!(a.text().starts_with(text), "{}", a.text());
            assert_eq!(data(&host), before);
            assert_saved(&get(&host.app, PATH).await);
        });
    }
}
