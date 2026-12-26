//! The session routes (http-api.md §4.6, §9.3, §9.14, §9.18, §9.24).
#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only crate

mod common;

use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderValue, header};
use common::{
    Answer, Host, assert_answer, assert_step, assert_steps, call, get, on_host, on_server,
    on_three, recorded, register, request, send, send_body,
};
use serde_json::{Value, json};
use tokio::time::Instant;
use unsu_rpc::Request;
use unsu_structs::{IndexedSessions, Session, SessionRequest, SessionSpecificRequest};

const CREATE: &str = "/v1/session/create";
const UNKNOWN: &str = "00000000-0000-4000-8000-0000000000ff";

/// Registers `node` with these checks, all passing.
async fn with_node(host: &Host, node: &str, checks: &[&str]) {
    let checks = checks
        .iter()
        .map(|id| json!({ "CheckID": id, "Name": id, "Status": "passing" }));
    let checks: Vec<_> = checks.collect();
    let body = json!({ "Node": node, "Address": "192.0.2.51", "Checks": checks });
    register(&host.server, body).await;
}

/// Sends `body` to `path`; gives the status and the text of the answer.
async fn write(app: &Router, path: &str, body: impl Into<Body>) -> (u16, String) {
    outcome(&send_body(app, "PUT", path, body).await)
}

fn outcome(a: &Answer) -> (u16, String) {
    (a.status.as_u16(), a.text().to_owned())
}

fn refused(status: u16, text: impl Into<String>) -> (u16, String) {
    (status, text.into())
}

fn done(answer: bool) -> (u16, String) {
    (200, answer.to_string())
}

fn id(created: &Answer) -> String {
    assert_eq!(created.status, 200, "{}", created.text());
    created.json()["ID"].as_str().unwrap().to_owned()
}

/// Creates a session; gives its ID.
async fn create(app: &Router, body: &str) -> String {
    id(&send_body(app, "PUT", CREATE, body.to_owned()).await)
}

/// The session `id` as it is shown; `null` without one.
async fn shown(app: &Router, id: &str) -> Value {
    let a = get(app, &format!("/v1/session/info/{id}")).await;
    a.json().get_mut(0).map(Value::take).unwrap_or_default()
}

async fn sessions(app: &Router) -> usize {
    let a = get(app, "/v1/session/list").await;
    a.json().as_array().unwrap().len()
}

// req: API-001, API-002, API-004
#[test]
fn recorded_session_reads_match() {
    on_host("", async |host| {
        assert_steps(&host.app, "session", &["list-empty"]).await;
        with_node(&host, "client-1", &["serfHealth"]).await;
        // The fields of the step `create-full`.
        let request = SessionRequest {
            datacenter: "unsu-ref".into(),
            op: "create".into(),
            session: Session {
                name: "full".into(),
                node: "client-1".into(),
                behavior: "delete".into(),
                ttl: "60s".into(),
                lock_delay: 5_000_000_000,
                node_checks: Some(vec!["serfHealth".into()]),
                ..Session::default()
            },
            ..SessionRequest::default()
        };
        let id: String = call(&host.server, Request::SessionApply(Box::new(request))).await;
        let info = recorded("session", "info-full").with("s2", &id);
        assert_answer(&host.app, &info).await;
        let steps = ["info-unknown", "list-full", "node-full", "node-unknown"];
        assert_steps(&host.app, "session", &steps).await;
    });
}

// req: API-003
#[test]
fn an_empty_parameter_is_400() {
    on_server("", async |app| {
        // http-api.md §9.3.
        for (path, want) in [
            ("/v1/session/info/", "Missing session"),
            ("/v1/session/node/", "Missing node name"),
        ] {
            let a = get(&app, path).await;
            assert_eq!((a.status.as_u16(), a.text()), (400, want), "{path}");
            assert_eq!(a.header("x-consul-index"), None, "{path}");
        }
    });
}

// req: API-001, API-003
#[test]
fn session_writes_answer_as_recorded() {
    on_host("", async |host| {
        for node in ["node-1", "client-1"] {
            with_node(&host, node, &["serfHealth"]).await;
        }
        let [mut s1, mut s2] = [String::new(), String::new()];
        // Without the answers that name `server-1`: `info-defaults`, `list` and `renew-no-ttl`.
        for name in [
            "create-defaults",
            "node",
            "destroy",
            "destroy-again",
            "create-full",
            "info-full",
            "info-unknown",
            "list-full",
            "node-full",
            "node-unknown",
            "renew-ttl",
            "renew-unknown",
            "create-ttl-too-short",
            "create-bad-behavior",
            "create-unknown-node",
            "create-malformed",
            "create-get",
            "destroy-last",
        ] {
            let step = recorded("session", name).with("s1", &s1).with("s2", &s2);
            let a = send(&host.app, step.request()).await;
            assert_step(&step, a.status, &a.headers, &a.body);
            match name {
                "create-defaults" => s1 = id(&a),
                "create-full" => s2 = id(&a),
                _ => {}
            }
        }
        assert_eq!(sessions(&host.app).await, 0);
    });
}

// req: API-001, API-003
#[test]
fn a_default_session() {
    on_host("", async |host| {
        with_node(&host, "node-1", &["serfHealth"]).await;
        // http-api.md §4.6, §9.14
        for body in ["", "{}", "null"] {
            let id = create(&host.app, body).await;
            let mut got = shown(&host.app, &id).await;
            let index = got["CreateIndex"].take();
            assert_eq!(got["ModifyIndex"].take(), index);
            let want = json!({
                "ID": id, "Name": "", "Node": "node-1", "LockDelay": 15_000_000_000_u64,
                "Behavior": "release", "TTL": "", "NodeChecks": ["serfHealth"],
                "ServiceChecks": null, "CreateIndex": null, "ModifyIndex": null,
            });
            assert_eq!(got, want, "{body}");
        }
        for body in [" ", "\n\t "] {
            let want = refused(400, "Request decode failed: EOF");
            assert_eq!(write(&host.app, CREATE, body).await, want);
        }
        assert_eq!(sessions(&host.app).await, 3);
    });
}

/// The lines of section `n` of the recording for http-api.md §9.14.
fn recording(n: u8) -> impl Iterator<Item = &'static str> {
    let log = include_str!("../../../fixtures/api/server-agent/logs/w19-1.txt");
    let (_, rest) = log.split_once(&format!("\n== {n}. ")).unwrap();
    let section = rest.split("\n== ").next().unwrap();
    section.lines().skip(1).map(str::trim_start)
}

/// The body of a line, and what follows it.
fn sent(line: &str) -> (&str, &str) {
    let at = line.find("}: ").unwrap() + 1;
    (&line[..at], &line[at + 2..])
}

/// A text without the quotes around it.
fn quoted(text: &str) -> &str {
    &text[1..text.len() - 1]
}

/// `body` for the node [`with_base`] registers, without a lock delay.
fn on_base(body: &str) -> String {
    let comma = if body == "{}" { "" } else { "," };
    format!(r#"{{"Node":"base","LockDelay":0{comma}{}"#, &body[1..])
}

/// Registers the node of the recording with these checks, which pass, but for `critical`.
async fn with_base(host: &Host, checks: &[&str], critical: &str) {
    let checks = checks.iter().map(|id| {
        let service = if *id == "svc1" { "svc" } else { "" };
        let status = if *id == critical {
            "critical"
        } else {
            "passing"
        };
        json!({ "CheckID": id, "Name": id, "ServiceID": service, "Status": status })
    });
    let checks: Vec<_> = checks.collect();
    let body = json!({ "Node": "base", "Address": "192.0.2.51",
        "Service": { "ID": "svc", "Service": "svc" }, "Checks": checks });
    register(&host.server, body).await;
}

const CHECKS: [&str; 4] = ["serfHealth", "chk1", "chk2", "svc1"];

/// Creates a session on the RPC port; its ID, or the error.
async fn applied(host: &Host, body: &str) -> Result<String, String> {
    let request = SessionRequest {
        op: "create".into(),
        session: serde_json::from_str(&on_base(body)).unwrap(),
        ..SessionRequest::default()
    };
    let request = Request::SessionApply(Box::new(request));
    let client = "127.0.0.1:40000".parse().unwrap();
    let reply = host.server.call(request, client).await?;
    let permit = reply.permit().await;
    reply.decode(&permit)
}

/// Whether the lists of the session `id` are those of `; info ...; Session.Get ...`, without the
/// second where both are alike.
async fn assert_lists(host: &Host, id: &str, want: &str, body: &str) {
    let want = want.strip_prefix("; info ").unwrap();
    let (info, stored) = want.split_once("; Session.Get ").unwrap_or((want, want));
    let [info, stored]: [Value; 2] = [info, stored].map(|s| serde_json::from_str(s).unwrap());
    let got = shown(&host.app, id).await;
    let list = |key| got.get(key).cloned().unwrap_or_else(|| "NO KEY".into());
    let got = json!({ "Checks": list("Checks"), "NodeChecks": list("NodeChecks"),
        "ServiceChecks": list("ServiceChecks") });
    assert_eq!(got, info, "{body}");
    let request = SessionSpecificRequest {
        session_id: id.into(),
        ..SessionSpecificRequest::default()
    };
    let request = Request::SessionGet(Box::new(request));
    let got: IndexedSessions = call(&host.server, request).await;
    let got = &got.sessions.unwrap()[0];
    let got = json!({ "Checks": got.checks, "NodeChecks": got.node_checks,
        "ServiceChecks": got.service_checks });
    assert_eq!(got, stored, "{body}");
}

// req: API-001, API-003
#[test]
fn a_create_gives_the_recorded_lists() {
    on_three("", async |t| {
        with_base(&t.leader, &CHECKS, "").await;
        let mut lines = (1..=4).flat_map(recording).peekable();
        let mut seen = 0;
        while let Some(line) = lines.next() {
            let (number, line) = line.split_once(". ").unwrap();
            let (body, on_leader) = sent(line);
            let on_follower = lines.next_if(|line| line.starts_with("on the follower: "));
            let on_follower = on_follower.map(|line| line.split_once(": ").unwrap().1);
            for (host, want) in [
                (&t.leader, on_leader),
                (&t.follower, on_follower.unwrap_or(on_leader)),
            ] {
                let a = send_body(&host.app, "PUT", CREATE, on_base(body)).await;
                if number == "71" {
                    // ruling: M5-Q46
                    let text = "Request decode failed: null is no object in Alias.ServiceChecks";
                    assert_eq!(outcome(&a), refused(400, text));
                } else if let Some(lists) = want.strip_prefix("200") {
                    assert_lists(host, &id(&a), lists, body).await;
                } else {
                    let (status, text) = want.split_once(' ').unwrap();
                    let want = refused(status.parse().unwrap(), quoted(text));
                    assert_eq!(outcome(&a), want, "{body}");
                }
            }
            seen += 1;
        }
        assert_eq!(seen, 72);
    });
}

// req: API-001, API-003
#[test]
fn the_leader_adds_no_check() {
    on_host("", async |host| {
        with_base(&host, &CHECKS, "").await;
        let mut seen = 0;
        for line in recording(6) {
            let (body, want) = sent(line);
            let got = applied(&host, body).await;
            if let Some(lists) = want.strip_prefix("stored") {
                assert_lists(&host, &got.unwrap(), lists, body).await;
            } else {
                let text = want.strip_prefix("Error ").unwrap();
                assert_eq!(got.unwrap_err(), quoted(text), "{body}");
            }
            seen += 1;
        }
        assert_eq!(seen, 25);
    });
}

// req: API-001, API-003
#[test]
fn a_missing_or_critical_check_refuses_the_sessions_that_name_it() {
    on_host("", async |host| {
        let mut seen = 0;
        for line in recording(7) {
            let (state, line) = line.split_once(", ").unwrap();
            let (way, line) = line.split_once(' ').unwrap();
            let (body, want) = sent(line);
            if state == "no serfHealth" {
                with_base(&host, &CHECKS[1..], "").await;
            } else {
                with_base(&host, &CHECKS, state.strip_suffix(" critical").unwrap()).await;
            }
            let got = if way == "HTTP" {
                let a = send_body(&host.app, "PUT", CREATE, on_base(body)).await;
                if a.status == 200 {
                    "200".into()
                } else {
                    format!("{} \"{}\"", a.status.as_u16(), a.text())
                }
            } else {
                match applied(&host, body).await {
                    Ok(_) => "stored".into(),
                    Err(text) => format!("Error \"{text}\""),
                }
            };
            assert_eq!(got, want, "{state}, {way} {body}");
            seen += 1;
        }
        assert_eq!(seen, 56);
    });
}

// req: API-001, KV-001, CAT-001
#[test]
fn a_critical_check_ends_the_sessions_that_name_it() {
    on_host("", async |host| {
        let mut seen = 0;
        for line in recording(5) {
            let on_the_port = line.strip_prefix("0x04 ");
            let (body, ends) = sent(on_the_port.unwrap_or(line));
            for end in ends.split("; ") {
                let (check, end) = end.split_once(": ").unwrap();
                with_base(&host, &CHECKS, "").await;
                let id = if on_the_port.is_some() {
                    applied(&host, body).await.unwrap()
                } else {
                    create(&host.app, &on_base(body)).await
                };
                let lock = format!("/v1/kv/l?acquire={id}");
                assert_eq!(write(&host.app, &lock, "v").await, done(true));
                with_base(&host, &CHECKS, check).await;
                let is_alive = !shown(&host.app, &id).await.is_null();
                let key = get(&host.app, "/v1/kv/l").await.json();
                let got = match (is_alive, key[0].get("Session")) {
                    (true, Some(holder)) if *holder == id => "alive, lock held",
                    (false, None) => "gone, lock released",
                    other => panic!("{line} {check}: {other:?}"),
                };
                assert_eq!(got, end, "{line} {check}");
                let destroy = format!("/v1/session/destroy/{id}");
                assert_eq!(write(&host.app, &destroy, "").await, done(true));
                seen += 1;
            }
        }
        assert_eq!(seen, 84);
    });
}

// req: API-003
#[test]
fn a_list_of_checks_comes_once() {
    on_host("", async |host| {
        with_node(&host, "node-1", &["serfHealth", "c", "d"]).await;
        // ruling: M5-Q62
        for key in ["Checks", "NodeChecks"] {
            let other = key.to_lowercase();
            let body = format!(r#"{{"{key}":["c"],"{other}":["d"]}}"#);
            let text = format!("Request decode failed: the key \"{key}\" comes twice");
            let got = write(&host.app, CREATE, body).await;
            assert_eq!(got, refused(400, text));
        }
        // http-api.md §9.14: a `null` empties it.
        let id = create(&host.app, r#"{"checks":["c"],"Checks":null}"#).await;
        assert_eq!(shown(&host.app, &id).await["NodeChecks"], json!([]));
    });
}

// req: API-001, API-003
#[test]
fn other_keys_are_ignored() {
    on_host("", async |host| {
        with_node(&host, "node-1", &["serfHealth"]).await;
        // http-api.md §9.14
        let id = create(&host.app, r#"{"Nope":1,"Datacenter":"nope","ID":"x"}"#).await;
        assert_ne!(id, "x");
        assert_eq!(shown(&host.app, &id).await["ID"], id);
        // http-api.md §9.18, in the order of its checks.
        let enterprise =
            "Invalid query parameter: \"ns\" - Namespaces are a Consul Enterprise feature";
        for (query, body, want) in [
            ("ns=x&dc=nope", "{", refused(400, enterprise)),
            (
                "dc=nope",
                "{",
                refused(400, "Request decode failed: unexpected EOF"),
            ),
            (
                "dc=nope",
                r#"{"Datacenter":"unsu-ref"}"#,
                refused(500, "No path to datacenter"),
            ),
        ] {
            let got = write(&host.app, &format!("{CREATE}?{query}"), body).await;
            assert_eq!(got, want, "{query} {body}");
        }
        assert_eq!(sessions(&host.app).await, 1);
    });
}

// req: API-001, API-003
#[test]
fn refused_sessions() {
    on_host("", async |host| {
        with_node(&host, "node-1", &["serfHealth"]).await;
        let missing = "apply failed: Missing check 'none' registration";
        let whole = "Go value of type struct { LockDelay interface {}; *structs.Alias }";
        // http-api.md §9.14, §9.19; `fixtures/api/server-agent/logs/f9-1.txt`
        for (body, status, text) in [
            (
                r#"{"TTL":"15"}"#,
                500,
                r#"Session TTL '15' invalid: time: missing unit in duration "15""#,
            ),
            (
                r#"{"TTL":"24h1s"}"#,
                500,
                "Invalid Session TTL '86401000000000', must be between [10s=24h0m0s]",
            ),
            (
                r#"{"Behavior":"Release"}"#,
                500,
                "Invalid Behavior setting 'Release'",
            ),
            (r#"{"NodeChecks":["none"]}"#, 500, missing),
            (r#"{"Checks":["none"]}"#, 500, missing),
            (r#"{"ServiceChecks":[{"ID":"none"}]}"#, 500, missing),
            (
                r#"{"Node":"node-1","Node":"none"}"#,
                500,
                "apply failed: Missing node registration",
            ),
            (
                r#"{"TTL":15}"#,
                400,
                "Request decode failed: json: cannot unmarshal number into Go struct field .Alias.TTL of type string",
            ),
            (
                r#"{"LockDelay":"x"}"#,
                400,
                r#"Request decode failed: time: invalid duration "x""#,
            ),
            (
                "[]",
                400,
                &format!("Request decode failed: json: cannot unmarshal array into {whole}"),
            ),
        ] {
            let got = write(&host.app, CREATE, body).await;
            assert_eq!(got, refused(status, text), "{body}");
        }
        assert_eq!(sessions(&host.app).await, 0);
        let id = create(&host.app, r#"{"TTL":"0s","LockDelay":5}"#).await;
        let got = shown(&host.app, &id).await;
        assert_eq!(
            (&got["TTL"], &got["LockDelay"]),
            (&json!("0s"), &json!(5_000_000_000_u64))
        );
    });
}

// req: API-001, API-003, API-008
#[test]
fn renew_and_destroy() {
    const MAX: usize = 524_288;
    const STALE: &str = "Cannot specify ?stale with ?consistent, conflicting semantics.";
    on_host("", async |host| {
        with_node(&host, "node-1", &["serfHealth"]).await;
        let id = create(&host.app, r#"{"TTL":"10s"}"#).await;
        let [renew, destroy] = ["renew", "destroy"].map(|op| format!("/v1/session/{op}/{id}"));

        // http-api.md §9.18
        let enterprise =
            "Invalid query parameter: \"ns\" - Namespaces are a Consul Enterprise feature";
        for (query, text) in [
            ("index=abc", "Invalid index"),
            ("wait=abc", "Invalid wait time"),
            ("stale&consistent", STALE),
            ("max_stale=abc", "Invalid max_stale value \"abc\""),
        ] {
            let got = write(&host.app, &format!("{renew}?{query}"), "").await;
            assert_eq!(got, refused(400, text), "{query}");
            let a = send_body(&host.app, "PUT", &format!("{CREATE}?{query}"), "").await;
            let other = self::id(&a);
            let path = format!("/v1/session/destroy/{other}?{query}");
            assert_eq!(write(&host.app, &path, "").await, done(true), "{query}");
            assert_eq!(shown(&host.app, &other).await, Value::Null, "{query}");
        }
        let mut r = request("PUT", &renew);
        let value = HeaderValue::from_static("max-age=abc");
        r.headers_mut().insert(header::CACHE_CONTROL, value);
        let got = outcome(&send(&host.app, r).await);
        assert_eq!(got, refused(400, "Invalid Cache-Control header."));
        for path in [CREATE, &renew, &destroy, "/v1/session/renew/"] {
            let got = write(&host.app, &format!("{path}?ns=x"), "").await;
            assert_eq!(got, refused(400, enterprise), "{path}");
        }

        // http-api.md §9.3
        for path in ["/v1/session/renew/", "/v1/session/destroy/"] {
            let got = write(&host.app, path, "").await;
            assert_eq!(got, refused(400, "Missing session"), "{path}");
        }

        // http-api.md §9.14: only the size of the body counts.
        for path in [CREATE, &renew, &destroy] {
            let a = send_body(&host.app, "PUT", path, " ".repeat(MAX + 1)).await;
            let text = "Request body too large, max size: 524288 bytes";
            assert_eq!(outcome(&a), refused(413, text), "{path}");
            assert_eq!(a.header("connection"), Some("close"), "{path}");
            assert_eq!(a.header("x-consul-default-acl-policy"), None, "{path}");
        }

        // It does not wait, whatever `index` is.
        let start = Instant::now();
        let path = format!("{renew}?index=9999999&wait=10s");
        let a = send_body(&host.app, "PUT", &path, "x".repeat(MAX)).await;
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(a.status, 200);
        assert_eq!(a.json(), json!([shown(&host.app, &id).await]));
        assert_eq!(a.header("x-consul-index"), None);
        let got = write(&host.app, &destroy, "x".repeat(MAX)).await;
        assert_eq!(got, done(true));
        assert_eq!(shown(&host.app, &id).await, Value::Null);
        let text = format!("Session id '{id}' not found");
        assert_eq!(write(&host.app, &renew, "").await, refused(404, text));
    });
}

// req: API-001, API-003
#[test]
fn a_follower_answers_as_the_leader() {
    on_three("", async |t| {
        // http-api.md §9.6; `fixtures/api/server-agent/logs/f3-1.txt`
        for (host, prefix) in [(&t.leader, ""), (&t.follower, "rpc error making call: ")] {
            for (path, body, want) in [
                (
                    CREATE.to_owned(),
                    r#"{"Node":"none"}"#,
                    refused(
                        500,
                        format!("{prefix}apply failed: Missing node registration"),
                    ),
                ),
                (
                    CREATE.to_owned(),
                    r#"{"Behavior":"x"}"#,
                    refused(500, format!("{prefix}Invalid Behavior setting 'x'")),
                ),
                (
                    format!("{CREATE}?dc=nope"),
                    "{}",
                    refused(500, "No path to datacenter"),
                ),
                (
                    format!("/v1/session/renew/{UNKNOWN}"),
                    "",
                    refused(404, format!("Session id '{UNKNOWN}' not found")),
                ),
                (format!("/v1/session/destroy/{UNKNOWN}"), "", done(true)),
            ] {
                let got = write(&host.app, &path, body).await;
                assert_eq!(got, want, "{prefix}{path} {body}");
            }
        }
        with_node(&t.leader, "node-1", &["serfHealth"]).await;
        let id = create(&t.follower.app, "").await;
        // `stale` too is answered by the leader (rpc.md §9.16 g).
        let path = format!("/v1/session/renew/{id}?stale");
        let a = send_body(&t.follower.app, "PUT", &path, "").await;
        assert_eq!((a.status.as_u16(), &a.json()[0]["ID"]), (200, &json!(id)));
        let path = format!("/v1/session/destroy/{id}");
        assert_eq!(write(&t.follower.app, &path, "").await, done(true));
        assert_eq!(sessions(&t.leader.app).await, 0);
    });
}

// req: API-001, KV-001
#[test]
fn a_session_locks_a_key() {
    on_three("", async |t| {
        with_node(&t.leader, "node-1", &["serfHealth"]).await;
        let app = &t.leader.app;
        let acquire = async |id: &str| write(app, &format!("/v1/kv/l?acquire={id}"), "v").await;
        let key = async || get(app, "/v1/kv/l").await.json()[0].take();
        let first = create(app, r#"{"LockDelay":"1s"}"#).await;
        assert_eq!(acquire(&first).await, done(true));
        assert_eq!(key().await["Session"], first);
        let destroy = format!("/v1/session/destroy/{first}");
        assert_eq!(write(app, &destroy, "").await, done(true));
        assert_eq!(key().await.get("Session"), None);
        // server.md §6.3; the leader's clock moves only here.
        let clock = t.cluster.clock(t.numbers[0]);
        let second = create(app, "").await;
        clock.advance(Duration::from_millis(999));
        assert_eq!(acquire(&second).await, done(false));
        clock.advance(Duration::from_millis(1));
        assert_eq!(acquire(&second).await, done(true));
        assert_eq!(key().await["Session"], second);
    });
}

// req: API-003, SEC-009
#[test]
fn a_session_of_too_many_names_is_refused() {
    on_host("", async |host| {
        with_node(&host, "node-1", &["c"]).await;
        let create = async |names: usize| {
            let names = vec!["\"c\""; names].join(",");
            write(&host.app, CREATE, format!(r#"{{"Checks":[{names}]}}"#)).await
        };
        // ruling: M5-Q51: the decoder counts the names, the server also what it adds to them.
        let decoder = "Request decode failed: too many values";
        for (names, problem) in [
            (65_520, "too many values"),
            (65_534, "too many values"),
            (65_535, decoder),
        ] {
            assert_eq!(create(names).await, refused(400, problem), "{names}");
        }
        assert_eq!(sessions(&host.app).await, 0);
    });
}
