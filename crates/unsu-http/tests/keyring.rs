//! `/v1/operator/keyring` (agent-operations.md §8.2, §8.3; rulings M13-Q5, Q6, Q19).
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::collections::BTreeSet;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderValue, Request, header};
use common::support::{self, Cluster, NodeOpts, SERF_WAN, host, isolate, wait_until};
use common::{Answer, Host, get, request, send, send_body, with_body};
use serde_json::{Value, json};
use unsu_http::ConnInfo;

const RING: &str = "/v1/operator/keyring";
const RECORDED: &str = include_str!("../../../fixtures/server/m13/logs/e3-1.txt");

/// Key `<Kn>` of the recordings.
const fn key(n: usize) -> &'static str {
    [
        "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE=",
        "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDI=",
        "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDM=",
    ][n - 1]
}

/// Runs `test` with `n` servers that are in both pools and have `<K1>`, and the API of the first with `hcl`.
fn on_ring<T: Future<Output = ()> + 'static>(
    n: usize,
    hcl: &str,
    test: impl FnOnce(Cluster, Host) -> T + 'static,
) {
    let hcl = format!("encrypt = \"{}\"\n{hcl}\n", key(1));
    let mut sim = support::sim(200);
    let opts = NodeOpts {
        n,
        hcl: hcl.clone(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    sim.client("test", async move {
        c.started().await?;
        let first = format!("{}:{SERF_WAN}", turmoil::lookup(host(1)));
        for i in 2..=n {
            let node = c.node(i).unwrap();
            let wan = node.membership().wan().unwrap();
            wan.join(std::slice::from_ref(&first)).await?;
        }
        let node = c.node(1).unwrap();
        wait_until("both pools", || {
            let pools = node.membership();
            pools.lan().members().len() == n && pools.wan().unwrap().members().len() == n
        })
        .await?;
        drop(node);
        let host = Host::new(&c, 1, &hcl);
        test(c, host).await;
        Ok(())
    });
    sim.run().unwrap();
}

async fn change(app: &Router, method: &str, query: &str, body: &str) -> Answer {
    send_body(app, method, &format!("{RING}{query}"), body.to_owned()).await
}

fn of(n: usize) -> String {
    json!({ "Key": key(n) }).to_string()
}

/// What the recorded server said to `what`, without the time.
fn recorded(what: &str) -> (u16, String) {
    let asked = format!(" s1: {what} -> ");
    let line = RECORDED.lines().find_map(|l| Some(l.split_once(&asked)?.1));
    let (status, rest) = line.unwrap().split_once(' ').unwrap();
    let text = rest.split_once("; '").unwrap().1;
    let text = text.strip_suffix('\'').unwrap();
    let text = text.replace("\\n", "\n").replace("\\t", "\t");
    (status.parse().unwrap(), text)
}

// req: API-007, API-003
#[test]
fn the_recorded_refusals() {
    on_ring(1, "", async |_, host| {
        let app = &host.app;
        for (method, query, body) in [
            ("GET", "?local-only=x", ""),
            ("GET", "?relay-factor=6", ""),
            ("GET", "?relay-factor=x", ""),
            ("GET", "?relay-factor=-1", ""),
            ("POST", "", ""),
            ("POST", "", "{"),
            ("POST", "", r#"{"Bogus": 1, "Key": "<K2>"}"#),
            ("POST", "", r#"{"Key": 5}"#),
            ("POST", "", r#"["<K2>"]"#),
            ("POST", "?relay-factor=6", r#"{"Key": "<K2>"}"#),
            ("POST", "?local-only=true", r#"{"Key": "<K2>"}"#),
            ("DELETE", "?key=<K2>", ""),
        ] {
            let what = format!("{method} {RING}{query} {body}");
            let want = recorded(what.trim_end());
            let (query, body) = (query.replace("<K2>", key(2)), body.replace("<K2>", key(2)));
            let a = change(app, method, &query, &body).await;
            assert_eq!((a.status.as_u16(), a.text()), (want.0, &*want.1), "{what}");
        }
        let many = change(app, "GET", "?relay-factor=99999999999999999999", "").await;
        assert!(
            many.text().ends_with(": value out of range"),
            "{}",
            many.text()
        );
        // No datacenter is asked that there is not.
        let (_, want) = recorded(&format!("POST {RING} {{\"Key\": \"x\"}}"));
        let want = want.replace("3 errors", "2 errors");
        let (want, _) = want.rsplit_once('\n').unwrap();
        let a = change(app, "POST", "", r#"{"Key": "x"}"#).await;
        assert_eq!((a.status.as_u16(), a.text()), (500, want));
        assert_eq!(a.header("content-type"), Some("text/plain; charset=utf-8"));
    });
}

/// The rows of an answer with `keys` at all three, the first as the primary one.
fn rows(wan: &[bool], keys: &[&str]) -> Value {
    let all: serde_json::Map<_, _> = keys.iter().map(|k| ((*k).to_owned(), 3.into())).collect();
    let row = |wan: &bool| {
        json!({"WAN": wan, "Datacenter": "dc1", "Segment": "", "Keys": all,
            "PrimaryKeys": {keys[0]: 3}, "NumNodes": 3})
    };
    wan.iter().map(row).collect()
}

// req: API-007, SEC-002
#[test]
fn a_rotation() {
    // For the client agent, whose host is no member (ruling M13-Q19d).
    on_ring(3, "compat_mode = true", async |c, host| {
        let app = &host.app;
        let a = get(app, RING).await;
        assert_eq!(a.header("content-type"), Some("application/json"));
        assert_eq!(a.header("x-consul-index"), None);
        assert_eq!(a.json(), rows(&[true, false], &[key(1)]));
        // As recorded, in this order.
        assert!(
            a.text()
                .starts_with("[{\"WAN\":true,\"Datacenter\":\"dc1\",\"Segment\":\"\",\"Keys\":")
        );
        for query in [
            "?local-only",
            "?local-only=false",
            "?dc=nope",
            "?stale",
            "?list-primary",
        ] {
            let a = get(app, &format!("{RING}{query}")).await;
            assert_eq!(a.json(), rows(&[true, false], &[key(1)]), "{query}");
        }
        for query in ["?local-only=true", "?relay-factor=2&local-only=true"] {
            let a = get(app, &format!("{RING}{query}")).await;
            assert_eq!(a.json(), rows(&[false], &[key(1)]), "{query}");
        }
        let json = "application/json; charset=utf-8";
        for (method, kind) in [
            ("POST", json),
            ("PUT", json),
            ("DELETE", "application/x-www-form-urlencoded"),
        ] {
            // Refused by all: nobody has <K3>, and it is then the primary key.
            if method != "POST" {
                let n = if method == "PUT" { 3 } else { 2 };
                let a = change(app, method, "", &of(n)).await;
                let (_, want) = recorded(&format!("{method} {RING} {{\"Key\": \"<K{n}>\"}}"));
                let lines = |text: &str| -> BTreeSet<String> {
                    // Of the recorded cluster, but not of this one.
                    let others = ["dc2", " c1:", " t1:", "errors occurred"];
                    let here = text
                        .lines()
                        .filter(|l| !others.iter().any(|o| l.contains(o)));
                    here.map(|l| l.replace("4/4", "3/3")).collect()
                };
                assert_eq!(a.status, 500);
                assert_eq!(lines(a.text()), lines(&want), "{}", a.text());
                assert!(
                    a.text()
                        .starts_with("8 errors occurred:\n\t* WAN error: 3/3 ")
                );
            }
            let n = if method == "DELETE" { 1 } else { 2 };
            for _ in 0..2 {
                let a = change(app, method, "", &of(n)).await;
                assert_eq!((a.status.as_u16(), a.text()), (200, ""), "{method}");
                assert_eq!(a.header("content-type"), Some(kind), "{method}");
            }
        }
        // A client agent asks a server.
        let client = Host::client(&c, 1, &[2], "");
        assert_eq!(
            get(&client.app, RING).await.json(),
            rows(&[true, false], &[key(2)])
        );
    });
}

// req: API-007, SEC-002 (ruling M13-Q6)
#[test]
fn a_silent_node_hides_nothing() {
    on_ring(3, "", async |_, host| {
        isolate(3, &[1, 2]);
        let app = &host.app;
        let a = get(app, &format!("{RING}?local-only=true&partial")).await;
        let want = json!([{"WAN": false, "Datacenter": "dc1", "Segment": "", "Keys": {key(1): 2},
            "PrimaryKeys": {key(1): 2}, "NumNodes": 3,
            "Errors": ["dc1 (LAN) error: 2/3 nodes reported success"], "Silent": ["s3"]}]);
        assert_eq!((a.status.as_u16(), a.json()), (200, want));
    });
    on_ring(3, "", async |_, host| {
        isolate(3, &[1, 2]);
        let app = &host.app;
        let a = get(app, &format!("{RING}?local-only=true")).await;
        let what = format!("GET {RING}?local-only=true");
        let mut lines = RECORDED.lines().filter(|l| l.contains(&what));
        let first = lines.find_map(|l| l.split_once("-> 500 ")).unwrap();
        let first = first.1.split_once("; '").unwrap().1.trim_end_matches('\'');
        let first = first.replace("\\n", "\n").replace("\\t", "\t");
        let silent = "unsu: no answer from s3 (an unsu agent gives none without encrypt_verify_incoming, encrypt_verify_outgoing and a data_dir)";
        let want = format!("{}\n{silent}", first.replace("3/4", "2/3"));
        assert_eq!((a.status.as_u16(), a.text()), (500, &*want));
    });
    // Where nothing is known there is nothing to show.
    let off = "encrypt_verify_incoming = false";
    on_ring(1, off, async |_, host| {
        for query in ["", "?partial"] {
            let a = get(&host.app, &format!("{RING}{query}")).await;
            assert_eq!(a.status, 500);
            assert!(
                a.text()
                    .ends_with(" without encrypt_verify_incoming = true"),
                "{}",
                a.text()
            );
        }
    });
}

// req: API-007, ARC-6
#[test]
fn the_ninth_that_waits_gets_429() {
    on_ring(3, "", async |_, host| {
        isolate(3, &[1, 2]);
        let all: Vec<_> = (0..10)
            .map(|_| {
                let app = host.app.clone();
                tokio::spawn(async move { get(&app, &format!("{RING}?partial")).await.status })
            })
            .collect();
        let mut got = Vec::new();
        for one in all {
            got.push(one.await.unwrap().as_u16());
        }
        got.sort_unstable();
        assert_eq!(got, [vec![200; 9], vec![429]].concat());
    });
}

/// Also through a client agent, whose server has one more word in front.
// req: SEC-002
#[test]
fn a_client_agent_passes_the_429_on() {
    // The host of the test is no member (ruling M13-Q19d).
    on_ring(3, "compat_mode = true", async |c, host| {
        isolate(3, &[1, 2]);
        let all: Vec<_> = (0..9)
            .map(|_| {
                let app = host.app.clone();
                tokio::spawn(async move { get(&app, &format!("{RING}?partial")).await.status })
            })
            .collect();
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let client = Host::client(&c, 1, &[1], "compat_mode = true");
        let got = get(&client.app, RING).await;
        let want = "unsu: too many keyring operations at once; try again";
        assert_eq!((got.status.as_u16(), got.text()), (429, want));
        for one in all {
            assert_eq!(one.await.unwrap(), 200);
        }
    });
}

/// `r` with these for its `Host`, `Origin` and `Sec-Fetch-Site`.
fn with(mut r: Request<Body>, headers: &[(header::HeaderName, &'static str)]) -> Request<Body> {
    for (name, value) in headers {
        r.headers_mut()
            .insert(name, HeaderValue::from_static(value));
    }
    r
}

/// Each way to ask, from `client` to `local`.
async fn asked(
    app: &Router,
    client: &str,
    local: &str,
    more: &[(header::HeaderName, &'static str)],
) -> [u16; 4] {
    let mut got = [0; 4];
    for (got, method) in got.iter_mut().zip(["GET", "POST", "PUT", "DELETE"]) {
        // No change is made: nobody has the key, or all have it.
        let n = if method == "POST" { 1 } else { 3 };
        let mut r = with_body(
            request(method, RING),
            if method == "GET" {
                String::new()
            } else {
                of(n)
            },
        );
        let conn = ConnInfo::new(client.parse().unwrap(), local.parse().unwrap());
        r.extensions_mut().insert(conn);
        *got = send(app, with(r, more)).await.status.as_u16();
    }
    got
}

const DONE: [u16; 4] = [200, 200, 500, 200];
const REFUSED: [u16; 4] = [403; 4];

// req: SEC-005, SEC-002 (ruling M13-Q5)
#[test]
fn the_keys_are_not_for_everyone() {
    let list = |list: &str| format!("http_config {{ allow_write_http_from = [{list}] }}");
    for (hcl, client, local, want) in [
        (String::new(), "127.0.0.1:1", "127.0.0.1:8500", DONE),
        (String::new(), "[::1]:1", "[::1]:8500", DONE),
        (String::new(), "10.0.0.5:1", "10.0.0.5:8500", DONE),
        (String::new(), "[::ffff:10.0.0.5]:1", "10.0.0.5:8500", DONE),
        (String::new(), "10.0.0.9:1", "10.0.0.5:8500", REFUSED),
        (
            String::new(),
            "[::ffff:10.0.0.9]:1",
            "[::ffff:10.0.0.5]:8500",
            REFUSED,
        ),
        (list("\"10.0.0.9/32\""), "10.0.0.9:1", "10.0.0.5:8500", DONE),
        (
            list("\"10.0.0.9/32\""),
            "[::ffff:10.0.0.9]:1",
            "10.0.0.5:8500",
            DONE,
        ),
        // To read them counts as a write.
        (
            list("\"10.0.0.9/32\""),
            "10.0.0.8:1",
            "10.0.0.5:8500",
            REFUSED,
        ),
        (
            list("\"10.0.0.9/32\""),
            "127.0.0.1:1",
            "127.0.0.1:8500",
            REFUSED,
        ),
        (
            "compat_mode = true".into(),
            "10.0.0.9:1",
            "10.0.0.5:8500",
            DONE,
        ),
    ] {
        on_ring(1, &hcl.clone(), async move |_, host| {
            let got = asked(&host.app, client, local, &[]).await;
            assert_eq!(got, want, "{hcl:?} {client} {local}");
        });
    }
    on_ring(1, "", async |_, host| {
        let mut r = request("GET", RING);
        let conn = ConnInfo::new(
            "10.0.0.9:1".parse().unwrap(),
            "10.0.0.5:8500".parse().unwrap(),
        );
        r.extensions_mut().insert(conn);
        let a = send(&host.app, r).await;
        assert!(a.text().contains("allow_write_http_from"), "{}", a.text());
        assert!(!a.text().contains(key(1)));
    });
}

// req: SEC-010, SEC-002 (ruling M13-Q5)
#[test]
fn a_web_page_gets_no_keys() {
    let site = || header::HeaderName::from_static("sec-fetch-site");
    // Other reads are open to pages with this.
    let open = "http_config { response_headers { Access-Control-Allow-Origin = \"*\" } }";
    for (hcl, want) in [("", REFUSED), (open, REFUSED), ("compat_mode = true", DONE)] {
        on_ring(1, hcl, async move |_, host| {
            for local in ["127.0.0.1:8500", "10.0.0.5:8500"] {
                let client = local.replace("8500", "1");
                for more in [
                    &[(header::HOST, "evil.example:8500")][..],
                    &[(header::ORIGIN, "http://evil.example")],
                    &[(header::ORIGIN, "null")],
                    &[(site(), "cross-site")],
                    &[(site(), "same-site")],
                ] {
                    let got = asked(&host.app, &client, local, more).await;
                    assert_eq!(got, want, "{hcl} {local} {more:?}");
                }
                for more in [
                    &[(header::HOST, "localhost:8500")][..],
                    &[
                        (header::ORIGIN, "http://127.0.0.1:8500"),
                        (site(), "same-origin"),
                    ],
                    &[(site(), "none")],
                ] {
                    let got = asked(&host.app, &client, local, more).await;
                    assert_eq!(got, DONE, "{hcl} {local} {more:?}");
                }
            }
        });
    }
    // Nor does a link show them.
    on_ring(1, "", async move |_, host| {
        let link = with(request("GET", RING), &[(site(), "cross-site")]);
        let mode = header::HeaderName::from_static("sec-fetch-mode");
        let dest = header::HeaderName::from_static("sec-fetch-dest");
        let link = with(link, &[(mode, "navigate"), (dest, "document")]);
        assert_eq!(send(&host.app, link).await.status, 403);
    });
}
