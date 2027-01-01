//! `PUT /v1/txn` (http-api.md §4.7, §9.3, §9.6, §9.14, §9.15, §9.18, §9.21).
#![allow(clippy::unwrap_used, clippy::panic)] // test-only crate

mod common;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderName, HeaderValue, header};
use common::{
    Answer, Host, Three, call, cut, get, on_host, on_three, put, register, request, send,
    send_body, support::wait_until, with_body,
};
use serde_json::{Value, json};
use unsu_server::REQUEST_TOO_LARGE;
use unsu_state::KvRead as _;
use unsu_structs::{NodeService, TxnRequest, TxnResponse};

const TXN: &str = "/v1/txn";
const UNKNOWN: &str = "00000000-0000-4000-8000-0000000000ff";

/// Sends `body` with `query`.
async fn txn(app: &Router, query: &str, body: impl Into<Body>) -> Answer {
    send_body(app, "PUT", &format!("{TXN}{query}"), body).await
}

fn outcome(a: &Answer) -> (u16, String) {
    (a.status.as_u16(), a.text().to_owned())
}

/// As [`txn`], the status and the text of the answer.
async fn write(app: &Router, body: impl Into<Body>) -> (u16, String) {
    outcome(&txn(app, "", body).await)
}

fn refused(status: u16, text: impl Into<String>) -> (u16, String) {
    (status, text.into())
}

/// The 409 of these operations.
fn failed(errors: &[(usize, &str)]) -> Value {
    let errors = errors
        .iter()
        .map(|(i, what)| json!({ "OpIndex": i, "What": what }));
    json!({ "Results": null, "Errors": errors.collect::<Vec<_>>() })
}

fn kv(verb: &str, key: &str) -> Value {
    json!({ "KV": { "Verb": verb, "Key": key } })
}

fn set(key: &str) -> Value {
    json!({ "KV": { "Verb": "set", "Key": key, "Value": "dg==" } })
}

fn node(verb: &str, name: &str) -> Value {
    json!({ "Node": { "Verb": verb, "Node": { "Node": name, "Address": "192.0.2.1" } } })
}

fn service(verb: &str, id: &str) -> Value {
    json!({ "Service": { "Verb": verb, "Node": "n", "Service": { "ID": id, "Service": id } } })
}

fn check(verb: &str, id: &str) -> Value {
    json!({ "Check": { "Verb": verb, "Check": { "Node": "n", "CheckID": id, "Name": id } } })
}

/// A node `n` with the service `s` and the check `c1`, and the key `a`.
async fn with_state(host: &Host) {
    let body = json!({
        "Node": "n", "Address": "192.0.2.1", "Service": { "Service": "s" },
        "Check": { "Name": "c1" },
    });
    register(&host.server, body).await;
    put(&host.server, "a", 0, b"v").await;
}

fn keys(host: &Host) -> Vec<String> {
    host.server.reader().snapshot().kv_keys("", "").0
}

fn index(host: &Host) -> u64 {
    host.server.reader().snapshot().index()
}

/// Item `n` of the recordings.
macro_rules! log {
    ($n:literal) => {
        include_str!(concat!(
            "../../../fixtures/api/server-agent/logs/",
            $n,
            "-1.txt"
        ))
    };
}

/// The text that the recorder shows at the begin of `shown`.
fn quoted(shown: &str) -> String {
    let quote = shown.chars().next().unwrap();
    let mut text = String::new();
    let mut chars = shown.chars().skip(1);
    while let Some(c) = chars.next().filter(|c| *c != quote) {
        text.push(if c == '\\' {
            match chars.next().unwrap() {
                'n' => '\n',
                't' => '\t',
                c => c,
            }
        } else {
            c
        });
    }
    text
}

/// Compares `got` with the `shown` one: the status, whether there are index headers, and the body, in
/// which `N` stands for any index.
fn assert_shown(got: &Answer, shown: &str, sent: &str) {
    let (status, rest) = shown.split_once(' ').unwrap();
    let (has_headers, rest) = match rest.split_once("] ") {
        Some((headers, rest)) if headers.starts_with("[X-Consul-Knownleader: ") => {
            let known = headers.split([':', ';']).nth(1).unwrap().trim();
            assert_eq!(got.header("x-consul-knownleader"), Some(known), "{sent}");
            (true, rest)
        }
        _ => (false, rest),
    };
    let text = quoted(rest);
    assert_eq!(got.status.as_str(), status, "{sent}: {}", got.text());
    let last = got.header("x-consul-lastcontact");
    assert_eq!(last, has_headers.then_some("0"), "{sent}");
    if status == "400" {
        assert_eq!(got.text(), text, "{sent}");
        return;
    }
    let mut want: Value = serde_json::from_str(&text.replace(":N", ":0")).unwrap();
    let mut body = got.json();
    for part in [&mut want, &mut body] {
        without_indexes(part);
    }
    assert_eq!(body, want, "{sent}");
}

fn without_indexes(json: &mut Value) {
    match json {
        Value::Array(items) => items.iter_mut().for_each(without_indexes),
        Value::Object(members) => {
            for (key, value) in members {
                if ["Index", "CreateIndex", "ModifyIndex", "LockIndex"].contains(&&**key) {
                    *value = json!(0);
                }
                without_indexes(value);
            }
        }
        _ => {}
    }
}

// req: API-001
#[test]
fn a_transaction_is_a_put() {
    on_host("", async |host| {
        let a = send(&host.app, request("GET", TXN)).await;
        assert_eq!(a.header("allow"), Some("OPTIONS,PUT"));
    });
}

// req: API-001, API-002, API-004, TXN-001
#[test]
#[expect(clippy::too_many_lines, reason = "a table")]
fn metadata_only_for_reads() {
    on_host("", async |host| {
        with_state(&host).await;
        let with = |key: &str, field: &str, value: Value| {
            let mut op = kv(key, "a");
            op["KV"][field] = value;
            op
        };
        // http-api.md §9.15 and log `f14`
        let reads = [
            (json!([]), 200),
            (json!([{}]), 200),
            (json!([{ "KV": null }]), 200),
            (json!([kv("get", "a")]), 200),
            (json!([kv("get", "none")]), 409),
            (json!([kv("get-tree", "a")]), 200),
            (json!([kv("get-or-empty", "none")]), 200),
            (json!([with("check-index", "Index", json!(1))]), 409),
            (json!([kv("check-session", "a")]), 200),
            (
                json!([with("check-session", "Session", json!(UNKNOWN))]),
                409,
            ),
            (json!([kv("check-not-exists", "none")]), 200),
            (json!([kv("check-not-exists", "a")]), 409),
            (json!([node("get", "n")]), 200),
            (json!([node("get", "none")]), 409),
            (json!([service("get", "s")]), 200),
            (json!([service("get", "none")]), 409),
            (json!([check("get", "c1")]), 200),
            (json!([check("get", "none")]), 409),
            (json!([kv("get", "a"), node("get", "n"), {}]), 200),
        ];
        let unknown = [
            (json!([kv("frob", "a")]), 409),
            (json!([kv("", "a")]), 409),
            (json!([kv("get", "a"), kv("frob", "a")]), 409),
        ];
        let writes = [
            (json!([set("b")]), 200),
            (json!([kv("cas", "a")]), 409),
            (json!([kv("delete-cas", "a")]), 409),
            (json!([kv("delete-cas", "none")]), 200),
            (json!([with("lock", "Session", json!(UNKNOWN))]), 409),
            (json!([with("unlock", "Session", json!(UNKNOWN))]), 409),
            (json!([kv("delete", "none")]), 200),
            (json!([kv("delete-tree", "none")]), 200),
            (json!([node("frob", "n")]), 409),
            (json!([service("frob", "s")]), 409),
            (json!([check("frob", "c1")]), 409),
            (json!([set("b"), kv("frob", "a")]), 409),
            (json!([set("b"), kv("get", "none")]), 409),
            (json!([kv("get", "none"), set("b")]), 409),
            (json!([kv("get", "a"), set("b")]), 200),
            (json!([node("set", "n2")]), 200),
            (json!([node("cas", "n")]), 409),
            (json!([node("delete", "none")]), 200),
            (json!([set("b"), node("get", "none")]), 409),
        ];
        for (rows, meta) in [
            (&reads[..], Some((1, true))),
            (&unknown, Some((0, false))),
            (&writes, None),
        ] {
            for (sent, status) in rows {
                let a = txn(&host.app, "", sent.to_string()).await;
                assert_eq!(a.status, *status, "{sent}: {}", a.text());
                let kind = match status {
                    200 => "application/json",
                    _ => "application/json; charset=utf-8",
                };
                assert_eq!(a.header("content-type"), Some(kind), "{sent}");
                let mut want = json!({ "Results": null, "Errors": null });
                let got = a.json();
                let failed = *status == 409;
                assert_eq!(got["Results"].is_null(), failed, "{sent}");
                assert_eq!(got["Errors"].is_null(), !failed, "{sent}");
                want["Results"] = got["Results"].clone();
                want["Errors"] = got["Errors"].clone();
                let names = a.headers.keys().map(HeaderName::as_str);
                let mut names: Vec<_> = names.filter(|n| n.starts_with("x-consul-")).collect();
                names.sort_unstable();
                if let Some((index, known)) = meta {
                    want["Index"] = json!(index);
                    want["LastContact"] = json!(0);
                    want["KnownLeader"] = json!(known);
                    want["ConsistencyLevel"] = json!("");
                    want["NotModified"] = json!(false);
                    want["Backend"] = json!(0);
                    want["ResultsFilteredByACLs"] = json!(false);
                    let all = [
                        "x-consul-default-acl-policy",
                        "x-consul-knownleader",
                        "x-consul-lastcontact",
                    ];
                    assert_eq!(names, all, "{sent}");
                    let known = known.to_string();
                    assert_eq!(a.header("x-consul-knownleader"), Some(&*known), "{sent}");
                    assert_eq!(a.header("x-consul-lastcontact"), Some("0"), "{sent}");
                } else {
                    assert_eq!(names, ["x-consul-default-acl-policy"], "{sent}");
                }
                assert_eq!(got, want, "{sent}");
            }
        }
    });
}

/// The body of a line of a recording and what is shown after it.
fn sent(line: &str) -> Option<(&str, &str)> {
    let line = line.trim_start();
    if line.starts_with("no ") {
        return None;
    }
    line.split_once("]: ")
        .filter(|_| line.starts_with('['))
        .map(|(body, shown)| (&line[..=body.len()], shown))
}

// req: API-003, TXN-001
#[test]
fn type_errors_of_a_txn() {
    on_host("", async |host| {
        // http-api.md §9.19
        let mut sections = log!("w2").split("\n== ").map(str::trim_end);
        let section = sections.find_map(|s| s.strip_prefix("PUT /v1/txn\n"));
        let mut count = 0;
        for line in section.unwrap().lines() {
            let (body, shown) = line.trim_start().split_once(": 400 ").unwrap();
            let got = write(&host.app, body.to_owned()).await;
            assert_eq!(got, refused(400, quoted(shown)), "{body}");
            count += 1;
        }
        assert_eq!(count, 32);
        // §9.21, log `w17`
        let (_, section) = log!("w17").split_once("PUT /v1/txn\n  \"AI\":5").unwrap();
        let section = format!("  \"AI\":5{}", section.split("\n== ").next().unwrap());
        for line in section.lines() {
            let (more, shown) = line.trim_start().split_once(": 400 ").unwrap();
            let body =
                format!(r#"[{{"Service":{{"Verb":"set","Service":{{"Service":"s",{more}}}}}}}]"#);
            let got = write(&host.app, body).await;
            assert_eq!(got, refused(400, quoted(shown)), "{more}");
            count += 1;
        }
        assert_eq!(count, 32 + 8);
    });
}

// req: API-003, TXN-001
#[test]
fn keys_of_a_txn() {
    on_host("", async |host| {
        with_state(&host).await;
        let (mut count, mut other) = (0, 0);
        // http-api.md §9.21, log `w4`, up to the lists as they were sent
        for line in log!("w4").lines().skip(1) {
            let line = line.trim_start();
            if line.starts_with("== ") {
                break;
            }
            let (body, shown, key) = if let Some((body, shown)) = sent(line) {
                (body.to_owned(), shown, None)
            } else {
                let (kind, rest) = line.split_once(" with ").unwrap();
                let (rest, shown) = ["200", "400", "409", "no answer,"]
                    .iter()
                    .find_map(|s| rest.split_once(&format!(": {s} ")).map(|(a, b)| (a, s, b)))
                    .map(|(rest, status, shown)| (rest, format!("{status} {shown}")))
                    .unwrap();
                let shown = shown.leak();
                count += 1;
                let (inside, beside) = match rest.split_once(" and beside it ") {
                    Some((_, beside)) => ("", format!(",{beside}")),
                    None => (rest, String::new()),
                };
                let inside = if ["", "nothing"].contains(&inside) {
                    String::new()
                } else {
                    format!(",{inside}")
                };
                let op = match kind {
                    "Service" => format!(
                        r#""Verb":"set","Node":"n","Service":{{"Service":"s{count}","ID":"s{count}"{inside}}}{beside}"#
                    ),
                    "Node" => format!(
                        r#""Verb":"set","Node":{{"Node":"t{count}","Address":"192.0.2.1"{inside}}}{beside}"#
                    ),
                    "Check" => format!(
                        r#""Verb":"set","Check":{{"Node":"n","CheckID":"c{count}","Name":"c{count}"{inside}}}{beside}"#
                    ),
                    _ => format!(r#""Verb":"set","Key":"k{count}","Value":"dg=="{inside}{beside}"#),
                };
                let key = format!("with{count}");
                let body = format!("[{},{{\"{kind}\":{{{op}}}}}]", set(&key));
                (body, &*shown, Some(key))
            };
            let a = txn(&host.app, "", body.clone()).await;
            let status = match () {
                // ruling: M5-Q56
                () if body.contains(r#","destination_service_name""#)
                    || body.contains(r#"{"destination_service_name""#)
                    || body.contains(r#""Interval":"5s""#) =>
                {
                    200
                }
                // ruling: M5-Q55: kept, and checked as a registration's.
                () if body.contains(r#""Native":true"#) => 409,
                () if body.contains(r#""Locality""#) || body.contains(r#""Config""#) => 200,
                // ruling: M5-Q46
                () if body.contains(r#""Definition":null"#) => 200,
                () => 0,
            };
            if status == 0 {
                assert_shown(&a, shown, &body);
            } else {
                assert_eq!(a.status, status, "{body}: {}", a.text());
                other += 1;
            }
            // A refused key leaves nothing.
            if let Some(key) = key {
                assert_eq!(keys(&host).contains(&key), a.status == 200, "{body}");
            }
        }
        assert_eq!((count, other), (70, 7));
        let state = host.server.reader().snapshot();
        assert_eq!(state.node("t24").unwrap().partition, "");
        assert_eq!(state.node("t28").unwrap().datacenter, "nope");
        // An entry with `KV` and `Node` runs the `KV`, one with `Node` and `Service` the `Node`.
        assert!(state.node("both").is_none() && keys(&host).contains(&"both".to_owned()));
        assert!(state.node("both2").is_some() && state.node_service("n", "both2").is_none());
    });
}

// req: API-003, CAT-001, TXN-001
#[test]
fn ports_ai_and_connect_are_checked() {
    on_host("", async |host| {
        with_state(&host).await;
        // ruling: M5-Q55. http-api.md §9.20, §9.21
        let op = |more: Value| {
            let mut op = service("set", "web");
            let fields = more.as_object().unwrap().clone();
            op["Service"]["Service"]
                .as_object_mut()
                .unwrap()
                .extend(fields);
            op
        };
        for (more, what) in [
            (json!({ "AI": {} }), "ai is ent only feature"),
            (
                json!({ "Port": 70, "Ports": [{ "Name": "a", "Port": 80, "Default": true }] }),
                "Cannot set both Port and Ports",
            ),
        ] {
            let a = txn(&host.app, "", json!([set("b"), op(more)]).to_string()).await;
            assert_eq!(a.status, 409);
            let what = format!("1 error occurred:\n\t* {what}\n\n");
            assert_eq!(a.json(), failed(&[(1, &what)]));
        }
        assert_eq!(keys(&host), ["a"]);
        let more = json!({
            "Ports": [{ "Name": "a", "Port": 80, "Default": true }], "Locality": { "Region": "r" },
            "Connect": { "SidecarService": {} },
        });
        let a = txn(&host.app, "", json!([op(more)]).to_string()).await;
        assert_eq!(a.status, 200, "{}", a.text());
        let state = host.server.reader().snapshot();
        let stored: NodeService = (**state.node_service("n", "web").unwrap()).clone();
        assert_eq!((stored.port, stored.locality.is_some()), (80, true));
        assert!(stored.connect.sidecar_service.is_some());
    });
}

// req: API-003, CAT-001, TXN-001
#[test]
fn a_key_that_comes_twice() {
    on_host("", async |host| {
        with_state(&host).await;
        // http-api.md §9.14: the last text, and a fault in one that is replaced.
        let got = write(
            &host.app,
            r#"[{"KV":{"Verb":"get","verb":"set","Key":"x","KEY":"b","Value":"eA==","value":"dg=="}}]"#,
        );
        assert_eq!(got.await.0, 200);
        assert_eq!(get(&host.app, "/v1/kv/b?raw").await.text(), "v");
        for (sent, text) in [
            (
                r#"[{"KV":{"Verb":"set","Key":"c","Value":"!","Value":"dg=="}}]"#,
                "illegal base64 data at input byte 0",
            ),
            // ruling: M5-Q62: Consul merges the two.
            (
                r#"[{"KV":{"Verb":"set","Key":"c"},"kv":{"Value":"dg=="}}]"#,
                "the key \"KV\" comes twice",
            ),
            (
                r#"[{"Service":{"Verb":"set","Node":"n","Service":{"Service":"c"},"Service":{"Port":1}}}]"#,
                "the key \"Service\" comes twice",
            ),
        ] {
            let want = refused(400, format!("Failed to parse body: {text}"));
            assert_eq!(write(&host.app, sent).await, want, "{sent}");
        }
        // §9.21, log `w20`: the one with `Duration`, as the answer shows it.
        for (sent, shown) in [
            (
                r#"{"Interval":"10s","IntervalDuration":"20s"}"#,
                json!({ "Interval": "20s" }),
            ),
            (r#"{"TimeoutDuration":0,"Timeout":"10s"}"#, json!({})),
        ] {
            let sent = format!(
                r#"[{{"Check":{{"Verb":"set","Check":{{"Node":"n","Name":"d","Definition":{sent}}}}}}}]"#
            );
            let a = txn(&host.app, "", sent.clone()).await;
            assert_eq!(
                a.json()["Results"][0]["Check"]["Definition"],
                shown,
                "{sent}"
            );
        }
        assert_eq!(keys(&host), ["a", "b"]);
    });
}

// req: API-003, TXN-001
#[test]
fn txn_bodies() {
    on_host("", async |host| {
        for body in ["null", "[]", "[] x"] {
            let a = txn(&host.app, "", body).await;
            assert_eq!(
                (a.status.as_u16(), &a.json()["Results"]),
                (200, &json!([])),
                "{body}"
            );
        }
        let type_error = "json: cannot unmarshal object into Go value of type api.TxnOps";
        for (body, text) in [
            ("{}", type_error),
            ("", "EOF"),
            // ruling: M5-Q46
            ("[null]", "null is no object in the body"),
        ] {
            let want = refused(400, format!("Failed to parse body: {text}"));
            assert_eq!(write(&host.app, body).await, want, "{body}");
        }
        let got = write(&host.app, r#"[{"KV":{}}]"#).await;
        let text = "Invalid key in transaction: empty key name is not allowed";
        assert_eq!(got, refused(400, text));
        // http-api.md §9.14, log `f9`
        for (verb, shown) in [("\"SET\"", "SET"), ("null", ""), ("\"\"", "")] {
            let body = format!(r#"[{{"KV":{{"Verb":{verb},"Key":"a"}}}}]"#);
            let a = txn(&host.app, "", body).await;
            let what = format!("unknown KV operation: {shown}");
            assert_eq!(a.status, 409);
            assert_eq!(a.json()["Errors"], failed(&[(0, &what)])["Errors"]);
        }
        assert_eq!(keys(&host).len(), 0);
    });
}

// req: API-003, TXN-001, KV-001
#[test]
fn base64_values() {
    on_host("", async |host| {
        let body = |value: &str| {
            format!(
                r#"[{{"KV":{{"Verb":"set","Key":"a","Value":{value}}}}},{{"KV":{{"Verb":"get","Key":"a"}}}}]"#
            )
        };
        // http-api.md §9.21; all of them are in `decode.rs`.
        for (value, stored) in [
            (r#""dh==""#, json!("dg==")),
            (r#""\ndg=\r\n=""#, json!("dg==")),
            (r#""+/8=""#, json!("+/8=")),
            (r#""""#, Value::Null),
            ("null", Value::Null),
        ] {
            let a = txn(&host.app, "", body(value)).await;
            assert_eq!(a.status, 200, "{value}");
            let results = &a.json()["Results"];
            assert_eq!(results[0]["KV"]["Value"], Value::Null);
            assert_eq!(results[1]["KV"]["Value"], stored, "{value}");
            let read = get(&host.app, "/v1/kv/a").await;
            assert_eq!(read.json()[0]["Value"], stored, "{value}");
        }
        let before = index(&host);
        for (value, at) in [
            ("dg", 0),
            ("-_8=", 0),
            ("YW Jj", 2),
            ("dg=", 3),
            ("dg==dg==", 4),
        ] {
            let got = write(&host.app, body(&format!("\"{value}\""))).await;
            let text = format!("Failed to parse body: illegal base64 data at input byte {at}");
            assert_eq!(got, refused(400, text), "{value}");
        }
        assert_eq!(index(&host), before);
    });
}

// req: API-003, TXN-001, KV-001
#[test]
fn txn_keys_are_refused_not_cleaned() {
    on_host("", async |host| {
        let before = index(&host);
        // http-api.md §9.3; the last two follow its rules, but nothing shows them.
        let traversal = "invalid key name, path traversal is not allowed";
        let blank = "invalid key name, leading/trailing spaces are not allowed";
        for (key, text) in [
            ("/a", "invalid key name, must not begin with '/'"),
            ("../b", traversal),
            ("a/../b", traversal),
            ("", "empty key name is not allowed"),
            ("/../b", "invalid key name, must not begin with '/'"),
            ("a/..", traversal),
            // `fixtures/cli/more/f17-txn.txt`
            (" lead", blank),
            ("trail ", blank),
            (" ", blank),
        ] {
            for verb in ["set", "get", "get-tree", "delete-tree", "frob"] {
                let got = write(&host.app, json!([set("b"), kv(verb, key)]).to_string()).await;
                let want = refused(400, format!("Invalid key in transaction: {text}"));
                assert_eq!(got, want, "{verb} {key}");
            }
        }
        assert_eq!(index(&host), before);
        let stored = ["..a", "a/", "a/..b", "a/./b", "a//b", "n\nl"];
        let sets = json!(stored.map(set)).to_string();
        assert_eq!(write(&host.app, sets).await.0, 200);
        assert_eq!(keys(&host), stored);
    });
}

// req: API-003, TXN-001, KV-001
#[test]
fn txn_keys_follow_the_recording() {
    let all = include_str!("../../../fixtures/cli/more/f17-txn.txt");
    let mut sections = all.split("## ").skip(1);
    on_host("", async move |host| {
        let mut asked = 0;
        while let Some(section) = sections.next() {
            let (head, want) = section.split_once('\n').unwrap();
            let sent = head.strip_prefix("PUT /v1/txn, set ").unwrap();
            let op = json!([set(&quoted(sent))]).to_string();
            let got = write(&host.app, op).await;
            let (status, text) = want.trim_end().split_once(' ').unwrap();
            assert_eq!(got.0.to_string(), status, "{sent}");
            if status == "200" {
                // unsu writes the fields in another order.
                let text = text.replace("<n>", "0");
                let [mut got, mut want] =
                    [&got.1, &text].map(|t| serde_json::from_str::<Value>(t).unwrap());
                without_indexes(&mut got);
                without_indexes(&mut want);
                assert_eq!(got, want, "{sent}");
            } else {
                assert_eq!(got.1, text, "{sent}");
            }

            let (head, store) = sections.next().unwrap().split_once('\n').unwrap();
            assert_eq!(head, format!("{sent}: the store"));
            let store: Vec<String> = serde_json::from_str(store).unwrap();
            assert_eq!(keys(&host), store, "{sent}");
            // Each case began with an empty store.
            let empty = json!([kv("delete-tree", "x"), kv("delete-tree", "\t")]).to_string();
            assert_eq!(write(&host.app, empty).await.0, 200);
            asked += 1;
        }
        assert_eq!(asked, 9);
    });
}

const TOO_MANY: &str = "Transaction contains too many operations (129 > 128)";

// req: API-003, API-004, TXN-001
#[test]
fn the_order_of_the_checks() {
    on_host("", async |host| {
        let before = index(&host);
        let slash = "Invalid key in transaction: invalid key name, must not begin with '/'";
        let empty = "Invalid key in transaction: empty key name is not allowed";
        let base64 = "Failed to parse body: illegal base64 data at input byte 0";
        let nope = "Failed to parse body: json: unknown field \"Nope\"";
        let flags = "Failed to parse body: json: cannot unmarshal string into Go struct field \
                     KVTxnOp.KV.Flags of type uint64";
        let key = "Failed to parse body: json: cannot unmarshal number into Go struct field \
                   KVTxnOp.KV.Key of type string";
        let bad = json!({ "KV": { "Key": "b", "Value": "!" } });
        let unknown = json!({ "KV": { "Nope": 1 } });
        let many = |first: Value| {
            let mut ops = vec![set("b"); 129];
            ops[0] = first;
            json!(ops).to_string()
        };
        // http-api.md §9.21, log `w7`
        for (query, body, status, text) in [
            ("", many(set("/a")), 413, TOO_MANY),
            ("", many(set("")), 413, TOO_MANY),
            ("?dc=nope", many(set("b")), 413, TOO_MANY),
            ("?ns=x", many(set("b")), 413, TOO_MANY),
            ("", many(bad.clone()), 400, base64),
            ("", many(unknown.clone()), 400, nope),
            ("?dc=nope", json!([set("/a")]).to_string(), 400, slash),
            ("?ns=x", json!([set("/a")]).to_string(), 400, slash),
            (
                "?dc=nope",
                json!([set("b")]).to_string(),
                500,
                "No path to datacenter",
            ),
            (
                "?dc=nope",
                json!([kv("frob", "b")]).to_string(),
                500,
                "No path to datacenter",
            ),
            ("", json!([set("/a"), bad]).to_string(), 400, base64),
            ("", json!([bad, set("/a")]).to_string(), 400, base64),
            ("", json!([set("/a"), unknown]).to_string(), 400, nope),
            ("", json!([set("/a"), set("")]).to_string(), 400, slash),
            ("", json!([set(""), set("/a")]).to_string(), 400, empty),
            ("", r#"[{"KV":{"Flags":"1","Nope":1}}]"#.into(), 400, flags),
            ("", r#"[{"KV":{"Nope":1,"Flags":"1"}}]"#.into(), 400, nope),
            ("", r#"[{"KV":{"Value":"!","Key":5}}]"#.into(), 400, base64),
            ("", r#"[{"KV":{"Key":5,"Value":"!"}}]"#.into(), 400, key),
        ] {
            let got = outcome(&txn(&host.app, query, body.clone()).await);
            assert_eq!(got, refused(status, text), "{query} {body}");
        }
        for query in ["?ns=x", "?dc=nope"] {
            let a = txn(&host.app, query, "x".repeat(524_289)).await;
            assert_eq!(a.status, 413);
            assert_eq!(a.header("connection"), Some("close"));
            let text = "Request body(524289 bytes) too large, max size: 524288 bytes. See ";
            assert!(a.text().starts_with(text) && a.text().ends_with("#txn_max_req_len."));
        }
        assert_eq!(index(&host), before);

        // Log `w20`: the parameters of reads.
        let section = log!("w20").split("\n== 5. ").nth(1).unwrap();
        let section = section.split("\n== ").next().unwrap();
        let (mut count, large) = (0, "x".repeat(600_000));
        for line in section.lines().skip(1) {
            let (what, shown) = line.trim_start().split_once(": ").unwrap();
            let (what, query) = what.split_once(", ").unwrap();
            let body = match what {
                "a get" => json!([kv("get", "KEY")]).to_string(),
                "a get of /a" => json!([kv("get", "/a")]).to_string(),
                "129 gets" => json!(vec![kv("get", "KEY"); 129]).to_string(),
                "malformed" => "[".into(),
                "malformed after a get" => format!("[{},", kv("get", "KEY")),
                "an unknown key" => r#"[{"KV":{"Nope":1}}]"#.into(),
                "a body of 600000 bytes" => json!([{ "KV": { "Key": large } }]).to_string(),
                "no operation" => "[]".into(),
                "an unknown verb" => json!([kv("nope", "KEY")]).to_string(),
                "a set" => json!([set("KEY")]).to_string(),
                "a set of /a" => json!([set("/a")]).to_string(),
                "129 sets" => json!(vec![set("KEY"); 129]).to_string(),
                what => panic!("{what}"),
            };
            let a = txn(&host.app, query, body).await;
            let (status, text) = shown.split_once(' ').unwrap();
            assert_eq!(a.status.as_str(), status, "{line}");
            let start = if ["400", "500"].contains(&status) {
                assert_eq!(a.text(), quoted(text), "{line}");
                continue;
            } else {
                text
            };
            let has_metadata = start.starts_with("[X-Consul");
            let known = a.header("x-consul-knownleader");
            assert_eq!(known.is_some(), has_metadata, "{line}");
            count += 1;
            if what == "a set" {
                send(&host.app, request("DELETE", "/v1/kv/KEY")).await;
            }
        }
        assert_eq!(count, 1 + 6 + 6 + 1 + 1 + 4 + 6);
    });
}

// req: API-003, TXN-001
#[test]
fn txn_limits() {
    on_host("", async |host| {
        let before = index(&host);
        // http-api.md §4.7
        let mixed = (0..129).map(|i| match i % 4 {
            0 => set("b"),
            1 => node("set", "n2"),
            2 => kv("get", "b"),
            _ => json!({}),
        });
        for ops in [
            vec![kv("get", "b"); 129],
            vec![node("get", "n"); 129],
            vec![json!({}); 129],
            mixed.collect(),
        ] {
            let a = txn(&host.app, "", json!(ops).to_string()).await;
            assert_eq!(outcome(&a), refused(413, TOO_MANY));
            assert_eq!(a.header("connection"), None);
        }
        assert_eq!(index(&host), before);
        let sets: Vec<_> = (0..128).map(|i| set(&format!("k{i:03}"))).collect();
        assert_eq!(write(&host.app, json!(sets).to_string()).await.0, 200);
        assert_eq!(keys(&host).len(), 128);
        // §9.14
        let mut body = json!([set("big")]).to_string();
        body.extend(std::iter::repeat_n(' ', 524_288 - body.len()));
        assert_eq!(write(&host.app, body.clone()).await.0, 200);
        body.push(' ');
        assert_eq!(write(&host.app, body).await.0, 413);
    });
    let hcl = "limits {\n  txn_max_req_len = 3000\n  kv_max_value_size = 2000\n}\n";
    on_host(hcl, async |host| {
        let mut op = set("a");
        op["KV"]["Value"] = json!("dmFs".repeat(2500 / 4));
        assert_eq!(write(&host.app, json!([op]).to_string()).await.0, 200);
        let a = txn(&host.app, "", " ".repeat(3001)).await;
        assert!(a.text().contains("max size: 3000 bytes."), "{}", a.text());
    });
    on_host("limits {\n  txn_max_req_len = 8388608\n}\n", async |host| {
        let mut op = set("a");
        op["KV"]["Value"] = json!("dmFs".repeat(5 << 18));
        // It fits as it was sent. ruling: M5-Q50
        let got = write(&host.app, json!([op]).to_string()).await;
        assert_eq!(got.0, 200);
        op["KV"]["Value"] = json!("dmFs".repeat(6 << 18));
        let got = write(&host.app, json!([op]).to_string()).await;
        assert_eq!(got, refused(413, REQUEST_TOO_LARGE));
    });
}

// req: API-004, TXN-001
#[test]
fn the_parameters_of_reads() {
    on_host("", async |host| {
        with_state(&host).await;
        let read = json!([kv("get", "a")]).to_string();
        let write = json!([kv("get", "a"), set("b")]).to_string();
        let conflict = "Cannot specify ?stale with ?consistent, conflicting semantics.";
        // http-api.md §9.18
        for (query, cache, text) in [
            ("?index=abc", None, "Invalid index"),
            ("?wait=abc", None, "Invalid wait time"),
            ("?stale&consistent", None, conflict),
            ("?max_stale=abc", None, "Invalid max_stale value \"abc\""),
            ("", Some("max-age=abc"), "Invalid Cache-Control header."),
        ] {
            let with = |body: &str| {
                let r = request("PUT", &format!("{TXN}{query}"));
                let mut r = with_body(r, body.to_owned());
                if let Some(cache) = cache {
                    let cache = HeaderValue::from_static(cache);
                    r.headers_mut().insert(header::CACHE_CONTROL, cache);
                }
                r
            };
            let got = outcome(&send(&host.app, with(&read)).await);
            assert_eq!(got, refused(400, text), "{query}");
            let got = send(&host.app, with(&write)).await;
            assert_eq!(got.status, 200, "{query}");
        }
        let plain = outcome(&txn(&host.app, "", read.clone()).await);
        let start = tokio::time::Instant::now();
        for query in [
            "?ns=x",
            "?partition=x",
            "?stale",
            "?consistent",
            "?cached",
            "?index=1&wait=1s",
            "?index=99&wait=30s",
            "?dc=unsu-ref",
        ] {
            let a = txn(&host.app, query, read.clone()).await;
            assert_eq!(outcome(&a), plain, "{query}");
        }
        assert!(start.elapsed().as_secs() < 1, "{:?}", start.elapsed());
        let a = txn(&host.app, "?dc=nope", read).await;
        assert_eq!(outcome(&a), refused(500, "No path to datacenter"));
        assert_eq!(a.header("x-consul-knownleader"), None);
    });
}

// req: API-003, TXN-001, ARC-6
#[test]
fn a_cut_body_writes_nothing() {
    on_host("", async |host| {
        let whole = json!([set("a")]).to_string();
        // ruling: M5-Q48; http-api.md §9.23
        let got = write(&host.app, cut(whole)).await;
        assert_eq!(got, refused(400, "Failed to parse body: unexpected EOF"));
        assert_eq!(host.server.client_writes(), 0);
        assert_eq!(keys(&host).len(), 0);
    });
}

// req: API-003, TXN-001, WIRE-004
#[test]
fn a_txn_through_a_follower() {
    on_three("", async |t| {
        // ruling: M5-Q64: 40 of these fit neither into 32 MiB.
        for i in 0..40 {
            let value = vec![b'v'; 1 << 20];
            put(&t.leader.server, &format!("big/{i:02}"), 0, &value).await;
        }
        t.converged().await;
        let big = "the answer to the transaction would take more than 33554432 bytes, ask for \
                   less at once";
        // ruling: M5-Q67
        let long = "n".repeat(513);
        let name = "the name of the node has 513 bytes, at most 512 are allowed";
        for host in [&t.leader, &t.follower] {
            for (ops, errors) in [
                // http-api.md §9.6, §9.15
                (
                    json!([kv("cas", "big/00"), set("x"), node("frob", "n")]),
                    vec![
                        (0, "failed to set key \"big/00\", index is stale"),
                        (2, "unknown node operation: frob"),
                    ],
                ),
                (json!([set("x"), kv("get-tree", "big/")]), vec![(1, big)]),
                (json!([set("x"), node("set", &long)]), vec![(1, name)]),
            ] {
                let a = txn(&host.app, "", ops.to_string()).await;
                assert_eq!((a.status.as_u16(), a.json()), (409, failed(&errors)));
            }
            let a = txn(&host.app, "?dc=nope", json!([set("x")]).to_string()).await;
            assert_eq!(outcome(&a), refused(500, "No path to datacenter"));
        }
        assert_eq!(keys(&t.leader).len(), 40);
        let ops = json!([set("x"), kv("get", "x")]).to_string();
        let a = txn(&t.follower.app, "", ops).await;
        assert_eq!(a.json()["Results"][1]["KV"]["Value"], "dg==");
        // What it writes, `Txn.Apply` reads.
        let ops = json!({ "Ops": [{ "KV": { "Verb": "get", "DirEnt": { "Key": "x" } } }] });
        let r: TxnRequest = serde_json::from_value(ops).unwrap();
        let request = unsu_rpc::Request::TxnApply(Box::new(r));
        let got: TxnResponse = call(&t.follower.server, request).await;
        assert_eq!(got.results.unwrap().len(), 1);
    });
}

// req: TXN-001, API-006
#[test]
fn a_txn_that_reads_without_a_leader() {
    on_three("", async |t| {
        with_state(&t.leader).await;
        t.converged().await;
        let Three {
            cluster,
            leader,
            follower,
            numbers,
        } = t;
        drop(leader);
        cluster.crash(numbers[0]);
        cluster.crash(numbers[2]);
        wait_until("no leader", || follower.server.leader_addr().is_none())
            .await
            .unwrap();
        // rpc.md §9.22
        let read = json!([kv("get", "a"), node("get", "n")]).to_string();
        let a = txn(&follower.app, "?stale", read.clone()).await;
        assert_eq!(a.status.as_u16(), 200, "{}", a.text());
        let reply = a.json();
        assert_eq!(reply["Results"][0]["KV"]["Value"], "dg==");
        assert_eq!(reply["Results"][1]["Node"]["Node"], "n");
        assert_eq!(
            (&reply["Index"], &reply["KnownLeader"]),
            (&json!(1), &json!(false))
        );
        let age = reply["LastContact"].as_i64().unwrap();
        assert!(age >= 1_000_000, "{age}");
        assert_eq!(a.headers["x-consul-knownleader"], "false");
        assert_eq!(
            a.headers["x-consul-lastcontact"],
            (age / 1_000_000).to_string()
        );
        let gone = refused(500, "No cluster leader");
        assert_eq!(write(&follower.app, read).await, gone);
        // One that writes needs the leader, `stale` or not.
        let ops = json!([kv("get", "a"), set("x")]).to_string();
        assert_eq!(outcome(&txn(&follower.app, "?stale", ops).await), gone);
    });
}
