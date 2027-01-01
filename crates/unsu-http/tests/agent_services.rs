//! The agent's services, checks, health and maintenance (agent.md §4; rulings M9-Q10, Q11, Q14).
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)] // test-only crate

mod common;

use std::path::Path;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use axum::Router;
use common::support;
use common::{Answer, assert_answer, get, on_agent, on_server, recorded, request, send, send_body};
use kiyome_rpc::TokioNet;
use kiyome_xtask::fixtures::Scenario;
use regex::Regex;
use serde_json::{Value, json};
use tokio::time::Instant;
use unsu_agent::{Agent, Change, Client, Now, Own, RedbStore, Saved, Service, Store, StoreError};
use unsu_http::{Api, router};
use unsu_server::Gossip;

const SERVICE: &str = "/v1/agent/service/register";
const CHECK: &str = "/v1/agent/check/register";
/// The sections of the recorded calls that this file replays (agent.md §4).
const CALLS: &str = "fixtures/server/m9/logs/a3-1.txt";

fn file(path: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path)
}

async fn put(app: &Router, path: &str, body: impl ToString) -> (u16, String) {
    shown(&send_body(app, "PUT", path, body.to_string()).await)
}

fn shown(a: &Answer) -> (u16, String) {
    (a.status.as_u16(), a.text().to_owned())
}

/// `PUT`, answered 200 without a body.
async fn done(app: &Router, path: &str, body: impl ToString) {
    let body = body.to_string();
    assert_eq!(
        put(app, path, &body).await,
        (200, String::new()),
        "{path} {body}"
    );
}

async fn json_of(app: &Router, path: &str) -> Value {
    let a = get(app, path).await;
    assert_eq!(a.status, 200, "{path}: {}", a.text());
    a.json()
}

fn keys(of: &Value) -> Vec<&str> {
    of.as_object().unwrap().keys().map(String::as_str).collect()
}

/// Deregisters all of them.
async fn clear(app: &Router) {
    done(app, "/v1/agent/maintenance?enable=false", "").await;
    for (all, path) in [("services", "service"), ("checks", "check")] {
        for id in keys(&json_of(app, &format!("/v1/agent/{all}")).await) {
            let id = percent(id);
            done(app, &format!("/v1/agent/{path}/deregister/{id}"), "").await;
        }
    }
}

fn percent(id: &str) -> String {
    percent_encoding::percent_encode(id.as_bytes(), percent_encoding::NON_ALPHANUMERIC).to_string()
}

// req: API-001, API-003, API-005
#[test]
fn the_scenario_agent_is_answered_as_recorded() {
    on_agent("", async |app, _| {
        let scenario = Scenario::load(&file("fixtures/api/scenarios/agent.toml")).unwrap();
        for step in scenario.steps {
            assert_answer(&app, &recorded("agent", &step.name)).await;
        }
        assert_answer(&app, &recorded("conventions", "filter-selector-invalid")).await;
    });
}

/// A call of the recording and its answer.
struct Call {
    method: String,
    path: String,
    body: String,
    status: u16,
    text: String,
    headers: Value,
}

/// The calls of each section of [`CALLS`].
fn calls() -> Vec<(String, Vec<Call>)> {
    let log = std::fs::read_to_string(file(CALLS)).unwrap();
    let line = r#"^ *[\d.]+ (GET|PUT|POST|DELETE) (/\S*)(?: (.*?))? -> (\d+)(?: (.*?))?(?: (\{"(?:Allow|X-)[^}]*\}))?$"#;
    let line = Regex::new(line).unwrap();
    let title = Regex::new(r"^ *[\d.]+ === (.*)$").unwrap();
    let mut sections = Vec::new();
    for text in log.lines() {
        if let Some(found) = title.captures(text) {
            sections.push((found[1].to_owned(), Vec::new()));
        }
        let Some(found) = line.captures(text) else {
            continue;
        };
        let part = |i| found.get(i).map_or("", |m| m.as_str()).to_owned();
        let call = Call {
            method: part(1),
            path: part(2),
            body: part(3),
            status: part(4).parse().unwrap(),
            text: part(5),
            headers: serde_json::from_str(&part(6)).unwrap_or_default(),
        };
        sections.last_mut().unwrap().1.push(call);
    }
    sections
}

/// Whether unsu answers `call` in another way on purpose, and how.
// ruling: M9-Q11
fn other(call: &Call) -> Option<(u16, &'static str)> {
    let has = |part| call.body.contains(part);
    // The recording shows the connection closed there.
    if has("[null]") {
        Some((400, "Request decode failed: "))
    } else if has("\"consul\"") {
        Some((400, "the service ID \"consul\" is that of the servers"))
    } else {
        None
    }
}

// req: API-001, API-005
#[test]
fn the_recorded_calls_are_answered_as_recorded() {
    on_agent("", async |app, _| {
        let mut wrong = Vec::new();
        for (section, calls) in calls() {
            for mut call in calls {
                // The log has only the begin of this body.
                if call.body.contains("xxxxxxxx") {
                    continue;
                }
                if let Some((status, text)) = other(&call) {
                    (call.status, call.text) = (status, text.to_owned());
                }
                let Call {
                    method, path, body, ..
                } = &call;
                let a = send_body(&app, method, path, body.clone()).await;
                let (status, text) = shown(&a);
                let headers = call.headers.as_object();
                let same = headers.into_iter().flatten().all(|(name, value)| {
                    // Another hash. ruling: M9-Q10
                    a.header(name) == value.as_str() || name == "X-Consul-Contenthash"
                });
                // Of a 200 the scenario has the bodies.
                let same = same
                    && status == call.status
                    && (status == 200 || text.trim_end().starts_with(call.text.trim_end()));
                if !same {
                    wrong.push(format!(
                        "{section}: {method} {path} {body}: {} {} {}, got {status} {text}",
                        call.status, call.text, call.headers
                    ));
                }
            }
            clear(&app).await;
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

// req: API-001, API-005
#[test]
fn what_the_command_registers_is_shown_as_recorded() {
    on_agent("", async |app, _| {
        let log = file("fixtures/cli/more/f12-services.txt");
        let log = std::fs::read_to_string(log).unwrap();
        let put_line = r"(?m)^PUT (/v1/agent/service/register) body='(.*)\\n' -> (\d+)(?: (.*))?$";
        let put_line = Regex::new(put_line).unwrap();
        let mut seen = 0;
        // Those of a deregistration begin with services that the log does not name.
        for case in log.split(": requests\n").skip(1) {
            let sent: Vec<_> = put_line.captures_iter(case).collect();
            if sent.is_empty() {
                continue;
            }
            for call in &sent {
                let (status, text) = put(&app, &call[1], &call[2]).await;
                assert_eq!(status.to_string(), call[3], "{}: {text}", &call[2]);
                let want = call.get(4).map_or("", |m| m.as_str());
                assert!(text.starts_with(want), "{}: {text}", &call[2]);
            }
            let (_, listed) = case.split_once(": /v1/agent/services\n").unwrap();
            let listed = listed.lines().take_while(|l| l.starts_with('{'));
            let want: Vec<Value> = listed.map(|l| serde_json::from_str(l).unwrap()).collect();
            let all = json_of(&app, "/v1/agent/services").await;
            let got = all.as_object().unwrap().values().cloned();
            // The log leaves these out.
            let got = got.map(|mut service| {
                for key in ["Datacenter", "EnableTagOverride"] {
                    service.as_object_mut().unwrap().remove(key).unwrap();
                }
                service
            });
            assert_eq!(got.collect::<Vec<_>>(), want);
            seen += 1;
            clear(&app).await;
        }
        assert_eq!(seen, 18);
    });
}

/// `body` in the form of the recorded lines: `passing h1 ['h1a passing', 'h1b passing']`.
fn instances(body: &Value) -> Vec<String> {
    let one = |info: &Value| {
        let checks = info["Checks"].as_array().unwrap().iter();
        let check = |c: &Value| format!("'{} {}'", c["CheckID"], c["Status"]).replace('"', "");
        let mut checks: Vec<_> = checks.map(check).collect();
        checks.sort();
        let head = format!("{} {}", info["AggregatedStatus"], info["Service"]["ID"]);
        format!("{} [{}]", head.replace('"', ""), checks.join(", "))
    };
    let mut all: Vec<_> = match body {
        Value::Array(all) => all.iter().map(one).collect(),
        info => vec![one(info)],
    };
    all.sort();
    all
}

// req: API-001
#[test]
fn the_health_of_a_service_is_that_of_its_worst_check() {
    on_agent("", async |app, _| {
        let log = std::fs::read_to_string(file(CALLS)).unwrap();
        let read = r"^ *[\d.]+ +GET (/v1/agent/health/\S+) -> (\d+) (.*) \((\w+), (\S+)\)$";
        let read = Regex::new(read).unwrap();
        let change = Regex::new(r"^ *[\d.]+ PUT (\S+)(?: (\{.*\}))? -> 200$").unwrap();
        let section = log.split("=== the health of a service").nth(1).unwrap();
        let section = section.split("===").next().unwrap();
        let mut seen = 0;
        for line in section.lines() {
            if let Some(found) = change.captures(line) {
                done(&app, &found[1], found.get(2).map_or("", |m| m.as_str())).await;
            }
            let Some(found) = read.captures(line) else {
                continue;
            };
            seen += 1;
            let a = get(&app, &found[1]).await;
            assert_eq!(a.status.as_str(), &found[2], "{line}");
            assert_eq!(a.header("x-consul-reason"), Some(&found[4]), "{line}");
            assert_eq!(a.header("content-type"), Some(&found[5]), "{line}");
            if &found[5] == "text/plain" {
                assert_eq!(a.text(), &found[3], "{line}");
            } else {
                // The order varies there.
                let mut want: Vec<_> = found[3].split("; ").collect();
                want.sort_unstable();
                assert_eq!(instances(&a.json()), want, "{line}");
            }
        }
        assert_eq!(seen, 30);
    });
}

// req: API-005
#[test]
fn a_body_is_read_as_that_of_the_catalog() {
    on_agent("", async |app, _| {
        // http-api.md §9.20: both spellings, and any case.
        let body = json!({"name": "a", "enable_tag_override": true, "TAGS": ["t"],
            "tagged_addresses": {"lan": {"address": "192.0.2.9", "port": 1}},
            "check": {"checkid": "c", "ttl": "1h", "deregister_critical_service_after": "2h"}});
        done(&app, SERVICE, body).await;
        let service = json_of(&app, "/v1/agent/service/a").await;
        assert_eq!(service["EnableTagOverride"], true);
        assert_eq!(service["Tags"], json!(["t"]));
        assert_eq!(service["TaggedAddresses"]["lan"]["Address"], "192.0.2.9");
        for (id, spelling) in [("x", "ServiceID"), ("y", "service_id"), ("z", "SERVICEID")] {
            done(
                &app,
                CHECK,
                json!({"id": id, "Name": "n", "ttl": "1h", spelling: "a"}),
            )
            .await;
        }
        let checks = json_of(&app, "/v1/agent/checks").await;
        assert_eq!(keys(&checks), ["c", "x", "y", "z"]);
        for (_, check) in checks.as_object().unwrap() {
            assert_eq!(check["ServiceID"], "a");
            assert_eq!(check["ServiceTags"], json!(["t"]));
        }

        for (path, body, problem) in [
            // http-api.md §9.19
            (
                SERVICE,
                r#"{"Name": "a", "Port": "1"}"#,
                "json: cannot unmarshal string into Go struct field .Alias.Port of type int",
            ),
            (
                SERVICE,
                r#"{"Name": "a", "Nope": 1}"#,
                "json: unknown field \"Nope\"",
            ),
            (
                CHECK,
                r#"{"ID": 1, "TTL": "1h"}"#,
                "json: cannot unmarshal number into Go struct field .Alias.ID of type types.CheckID",
            ),
        ] {
            let want = (400, format!("Request decode failed: {problem}"));
            assert_eq!(put(&app, path, body).await, want, "{body}");
        }

        let long = json!({"Name": "a", "Meta": {"k": "v".repeat(600 << 10)}});
        let want = "Request body too large, max size: 524288 bytes";
        for path in [SERVICE, CHECK, "/v1/agent/check/update/c"] {
            assert_eq!(
                put(&app, path, &long).await,
                (413, want.to_owned()),
                "{path}"
            );
        }
    });
}

// req: API-003
#[test]
fn the_lists_take_a_filter() {
    on_agent("", async |app, _| {
        done(&app, SERVICE, json!({"Name": "a", "Tags": ["x"]})).await;
        let check = |id: &str, status: &str| json!({"CheckID": id, "TTL": "1h", "Status": status});
        let checks = json!([check("up", "passing"), check("down", "critical")]);
        done(&app, SERVICE, json!({"Name": "B", "Checks": checks})).await;
        for (path, want) in [
            ("services", vec!["B", "a"]),
            ("services?filter=x%20in%20Tags", vec!["a"]),
            ("services?filter=Service%20!=%20a", vec!["B"]),
            ("checks?filter=Status%20==%20passing", vec!["up"]),
            ("checks?filter=ServiceName%20==%20a", vec![]),
        ] {
            let got = json_of(&app, &format!("/v1/agent/{path}")).await;
            assert_eq!(keys(&got), want, "{path}");
        }
    });
}

// req: API-001
#[test]
fn an_id_may_have_any_character() {
    on_agent("", async |app, _| {
        for id in ["b/1", "a b", "z\u{fc}rich", "100%", "?q"] {
            let sent = percent(id);
            done(
                &app,
                SERVICE,
                json!({"Name": "n", "ID": id, "Check": {"TTL": "1h"}}),
            )
            .await;
            let one = json_of(&app, &format!("/v1/agent/service/{sent}")).await;
            assert_eq!(one["ID"], id);
            done(
                &app,
                &format!("/v1/agent/check/pass/{}", percent(&format!("service:{id}"))),
                "",
            )
            .await;
            done(
                &app,
                &format!("/v1/agent/service/maintenance/{sent}?enable=true"),
                "",
            )
            .await;
            done(
                &app,
                &format!("/v1/agent/service/maintenance/{sent}?enable=false"),
                "",
            )
            .await;
            let health = json_of(&app, &format!("/v1/agent/health/service/id/{sent}")).await;
            assert_eq!(health["AggregatedStatus"], "passing", "{id}");
            done(&app, &format!("/v1/agent/service/deregister/{sent}"), "").await;
        }
        assert_eq!(json_of(&app, "/v1/agent/services").await, json!({}));
    });
}

/// What `fixtures/server/m12/d2.py` saw of `?hash=` (cache.md §7).
fn seen_of_hash() -> String {
    std::fs::read_to_string(file("fixtures/server/m12/logs/d2-1.txt")).unwrap()
}

/// The service of `d2.py`, with `more`.
fn web(more: &Value) -> Value {
    let mut body = json!({"ID": "web", "Name": "web", "Port": 80, "Tags": ["a", "b"],
        "Meta": {"k": "v", "l": "w"}, "Address": "192.0.2.1"});
    let more = more.as_object().unwrap().clone();
    body.as_object_mut().unwrap().extend(more);
    body
}

const WEB: &str = "/v1/agent/service/web";

async fn hash(app: &Router) -> String {
    let a = get(app, WEB).await;
    let hash = a.json()["ContentHash"].as_str().unwrap().to_owned();
    assert_eq!(a.header("x-consul-contenthash"), Some(&*hash));
    // ruling: M9-Q10
    let is_one = hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit());
    assert!(is_one && hash == hash.to_lowercase(), "{hash}");
    hash
}

/// A client agent `node` without a server, whose services are in `dir`.
async fn alone(dir: &Path, node: &str) -> (Router, Agent, Api) {
    alone_with(dir, node, Arc::new(RedbStore::open(dir).unwrap())).await
}

async fn alone_with(dir: &Path, node: &str, store: Arc<dyn Store>) -> (Router, Agent, Api) {
    let hcl = format!("datacenter = \"{node}-dc\"\nnode_name = \"{node}\"\n");
    let cfg = support::config(dir, "", &hcl);
    let client = Client::of(TokioNet, Arc::clone(&cfg), Vec::new());
    let with = (Arc::clone(&cfg), Own::new(&cfg, 7));
    let env = support::env(1);
    let started = Agent::start(
        client.clone().into(),
        store,
        Vec::new(),
        with,
        Gossip::default(),
        common::endless(&env),
        env,
    );
    let agent = started.await.unwrap();
    let api = Api::new(client, cfg, Gossip::default()).with_own(agent.clone());
    (router(api.clone()), agent, api)
}

fn proxy(more: &Value) -> Value {
    let mut proxy = json!({"DestinationServiceName": "x"});
    let more = more.as_object().unwrap().clone();
    proxy.as_object_mut().unwrap().extend(more);
    json!({"Kind": "connect-proxy", "Proxy": proxy})
}

/// The registrations of `d2.py`: how it calls them, and what each has instead of [`web`].
fn changes() -> Vec<(&'static str, Value)> {
    let beat = json!({"CheckID": "w1", "TTL": "300s"});
    let mut passing = beat.clone();
    passing["Status"] = "passing".into();
    vec![
        ("the same again", json!({})),
        ("tags in another order", json!({"Tags": ["b", "a"]})),
        ("a tag twice", json!({"Tags": ["a", "b", "b"]})),
        ("another tag", json!({"Tags": ["a", "c"]})),
        ("no tags", json!({"Tags": null})),
        ("tags []", json!({"Tags": []})),
        (
            "meta in another order",
            json!({"Meta": {"l": "w", "k": "v"}}),
        ),
        ("another meta", json!({"Meta": {"k": "v"}})),
        ("no meta", json!({"Meta": null})),
        ("meta {}", json!({"Meta": {}})),
        ("port", json!({"Port": 81})),
        ("no port", json!({"Port": 0})),
        ("address", json!({"Address": "192.0.2.2"})),
        ("no address", json!({"Address": ""})),
        ("EnableTagOverride", json!({"EnableTagOverride": true})),
        (
            "weights 1 1, the default",
            json!({"Weights": {"Passing": 1, "Warning": 1}}),
        ),
        ("weights", json!({"Weights": {"Passing": 2, "Warning": 1}})),
        (
            "tagged address",
            json!({"TaggedAddresses": {"lan": {"Address": "192.0.2.9", "Port": 1}}}),
        ),
        ("another name", json!({"Name": "web2"})),
        ("token", json!({"Token": "of the body"})),
        ("a check", json!({"Check": beat})),
        ("a check, passing", json!({"Check": passing})),
        ("Connect.Native", json!({"Connect": {"Native": true}})),
        ("Kind typical by name", json!({"Kind": ""})),
        ("a proxy", proxy(&json!({}))),
        ("a proxy with config", proxy(&json!({"Config": {"a": 1}}))),
        (
            "a proxy with an upstream",
            proxy(&json!({"Upstreams": [{"DestinationName": "y", "LocalBindPort": 9}]})),
        ),
        (
            "locality",
            json!({"Locality": {"Region": "r", "Zone": "z"}}),
        ),
        ("ns default", json!({"Namespace": "default"})),
        (
            "socket",
            json!({"Port": 0, "SocketPath": "/tmp/s", "Address": ""}),
        ),
        ("sidecar", json!({"Connect": {"SidecarService": {}}})),
    ]
}

// req: BQ-3, API-001 (ruling: M12-Q7)
#[tokio::test(start_paused = true)]
async fn the_hash_is_of_what_is_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let (app, _agent, _) = alone(dir.path(), "n1").await;
    let changes = changes();
    let line = Regex::new(r"(?m)^ *[\d.]+ (.+?): (\d+) .*hash (\w+) -> (\w+) (the same|ANOTHER); ")
        .unwrap();
    let log = seen_of_hash();
    let rows: Vec<_> = line
        .captures_iter(&log)
        .map(|c| c.extract::<5>().1)
        .collect();
    assert_eq!(rows.len(), changes.len());
    done(&app, SERVICE, web(&json!({}))).await;
    let base = hash(&app).await;
    let mut hashes = vec![(rows[0][2], base.clone())];
    for ([what, code, before, after, _], (name, more)) in rows.iter().zip(&changes) {
        assert_eq!(what, name);
        done(&app, SERVICE, web(&json!({}))).await;
        assert_eq!(
            (hash(&app).await, *before),
            (base.clone(), rows[0][2]),
            "{what}"
        );
        let (got, text) = put(&app, SERVICE, web(more)).await;
        // unsu has no sidecars yet, so its hash stays too.
        let code = if *what == "sidecar" { "400" } else { code };
        assert_eq!(got.to_string(), code, "{what}: {text}");
        hashes.push((*after, hash(&app).await));
    }
    // Two are alike where Consul's are.
    for (i, (theirs, ours)) in hashes.iter().enumerate() {
        for (j, (other, own)) in hashes.iter().enumerate() {
            assert_eq!(theirs == other, ours == own, "{i} {j}: {theirs} {other}");
        }
    }
    assert!(log.contains("c1 29395f8e28ef3018, c2 29395f8e28ef3018, the server 29395f8e28ef3018"));
}

/// The hash of each of [`changes`] as a service of its own, but for the two that are refused.
async fn hashes(app: &Router, is_new: bool) -> Vec<String> {
    let mut hashes = Vec::new();
    for (i, (_, more)) in changes().iter().enumerate() {
        let mut body = web(more);
        body["ID"] = format!("s{i}").into();
        if is_new {
            put(app, SERVICE, &body).await;
        }
        let shown = get(app, &format!("/v1/agent/service/s{i}")).await;
        hashes.extend(shown.header("x-consul-contenthash").map(str::to_owned));
    }
    assert_eq!(hashes.len(), 29);
    hashes
}

// req: BQ-3, API-001 (ruling: M12-Q7)
#[test]
fn the_hash_is_the_same_everywhere() {
    on_agent("", async |server, _| {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let here = hashes(&server, true).await;
        // At clients, each in a datacenter of its own.
        let (app, ..) = alone(dirs[0].path(), "n1").await;
        assert_eq!(hashes(&app, true).await, here);
        let (app, agent, _) = alone(dirs[1].path(), "n2").await;
        assert_eq!(hashes(&app, true).await, here);
        agent.shutdown().await;
        drop((app, agent));
        let (app, ..) = alone(dirs[1].path(), "n2").await;
        assert_eq!(hashes(&app, false).await, here);
    });
}

/// The status and the text of `path`, and how long that took.
async fn timed(app: &Router, path: &str) -> (Duration, Answer) {
    let start = Instant::now();
    let answer = get(app, path).await;
    (start.elapsed(), answer)
}

// req: BQ-3, API-004 (ruling: M12-Q7)
#[tokio::test(start_paused = true)]
async fn waits_as_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let (app, _agent, api) = alone(dir.path(), "n1").await;
    let base = web(&json!({}));
    done(&app, SERVICE, &base).await;
    let own = hash(&app).await;
    // Else its upper case would be the same.
    assert!(own.bytes().any(|b| b.is_ascii_lowercase()), "{own}");
    let theirs = "29395f8e28ef3018";
    let line = Regex::new(r"(?m)c1 agent/(\S+wait=\S+) -> (\d+) .*?; ([\d.]+) s; (.*)$").unwrap();
    let mut seen = 0;
    for [path, code, took, text] in line.captures_iter(&seen_of_hash()).map(|c| c.extract().1) {
        let path = path
            .replace(&theirs.to_uppercase(), &own.to_uppercase())
            .replace(theirs, &own)
            .replace("hash=29395f8e&", &format!("hash={}&", &own[..8]));
        let (ours, a) = timed(&app, &format!("/v1/agent/{path}")).await;
        let took: f64 = took.parse().unwrap();
        // The recorder gave up after 30 s.
        let (code, least) = if code == "0" {
            ("200", 300.)
        } else {
            (code, took.floor())
        };
        assert_eq!(a.status.as_str(), code, "{path}");
        let ours = ours.as_secs_f64();
        assert!(
            (least..=least * 17. / 16. + 0.01).contains(&ours),
            "{path}: {ours} {took}"
        );
        match code {
            "200" => assert_eq!(a.header("x-consul-contenthash"), Some(&*own)),
            _ => assert_eq!(a.text(), text, "{path}"),
        }
        seen += 1;
    }
    assert_eq!(seen, 23);
    let waits = format!("{WEB}?hash={own}");
    for (wait, least) in [("", 300.), ("&wait=", 300.), ("&wait=20m", 600.)] {
        let (took, a) = timed(&app, &format!("{waits}{wait}")).await;
        assert_eq!(a.status, 200);
        assert!(
            (least..=least * 17. / 16.).contains(&took.as_secs_f64()),
            "{wait}"
        );
    }
    let head = send(&app, request("HEAD", &waits)).await;
    assert_eq!(head.status, 405);

    // What happens after a second, and when the waiter gets which answer.
    let check = json!({"ID": "x1", "Name": "x1", "ServiceID": "web", "TTL": "300s"}).to_string();
    let same = base.to_string();
    let changed = web(&json!({"Port": 5})).to_string();
    for (method_path, body, wakes) in [
        (SERVICE, &*same, false),
        (CHECK, &*check, false),
        ("/v1/agent/check/pass/x1", "", false),
        ("/v1/agent/check/deregister/x1", "", false),
        ("/v1/agent/service/maintenance/web?enable=true", "", false),
        ("/v1/agent/service/maintenance/web?enable=false", "", false),
        (SERVICE, r#"{"Name": "other"}"#, false),
        (SERVICE, &*changed, true),
        (SERVICE, &*same, true),
        ("/v1/agent/service/deregister/web", "", true),
    ] {
        let path = format!("{WEB}?wait=3s&hash={}", hash(&app).await);
        let job = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            done(&app, method_path, body).await;
        };
        let ((took, a), ()) = tokio::join!(timed(&app, &path), job);
        let took = took.as_secs_f64();
        let range = if wakes { 1.0..1.1 } else { 3.0..3.2 };
        assert!(range.contains(&took), "{method_path} {body}: {took}");
        if method_path.contains("deregister/web") {
            assert_eq!(shown(&a), (404, "unknown service ID: web".to_owned()));
        } else {
            assert_eq!(a.json()["Port"], if body == changed { 5 } else { 80 });
        }
    }
    let (took, a) = timed(&app, &waits).await;
    assert_eq!((took, a.status.as_u16()), (Duration::ZERO, 404));
    // The agent stops: at once, with what is there.
    done(&app, SERVICE, &base).await;
    let stops = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        api.stopping().cancel();
    };
    let ((took, a), ()) = tokio::join!(timed(&app, &waits), stops);
    assert!((1.0..1.1).contains(&took.as_secs_f64()), "{took:?}");
    assert_eq!(a.header("x-consul-contenthash"), Some(&*own));
}

/// Knows whether the services that it was given are still in memory.
#[derive(Default)]
struct Watching(Mutex<Vec<Weak<Service>>>);

impl Store for Watching {
    fn load(&self, _: Now) -> Result<Saved, StoreError> {
        Ok(Saved::default())
    }

    fn commit(&self, change: &Change, _: bool) -> Result<(), StoreError> {
        let services = change.services.values().flatten().map(Arc::downgrade);
        self.0.lock().unwrap().extend(services);
        Ok(())
    }
}

// Else each waiter can keep another whole state, up to the longest wait.
// req: BQ-3
#[tokio::test(start_paused = true)]
async fn a_waiter_keeps_no_old_state() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Watching::default());
    let (app, _agent, _) = alone_with(dir.path(), "n1", store.clone()).await;
    let there = || {
        let services = store.0.lock().unwrap();
        let there = services.iter().map(|s| s.strong_count() > 0);
        there.collect::<Vec<_>>()
    };
    done(&app, SERVICE, web(&json!({}))).await;
    done(&app, SERVICE, r#"{"Name": "other"}"#).await;
    let path = format!("{WEB}?wait=1m&hash={}", hash(&app).await);
    let job = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(there(), [true, true]);
        done(&app, SERVICE, r#"{"Name": "other", "Port": 5}"#).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(there(), [true, false, true]);
    };
    let ((took, _), ()) = tokio::join!(timed(&app, &path), job);
    assert!(took >= Duration::from_secs(60), "{took:?}");
}

// ruling: M9-Q14
// req: API-001, API-005
#[test]
fn only_the_token_of_the_request_counts() {
    on_agent("", async |app, agent| {
        let stored = |id: &str| agent.local().service(id).unwrap().token.expose().to_owned();
        for (name, value) in [
            ("x-consul-token", "of-the-request"),
            ("authorization", "Bearer of-the-request"),
        ] {
            let mut r = request("PUT", SERVICE);
            r.headers_mut().insert(name, value.parse().unwrap());
            let r = common::with_body(r, r#"{"Name": "h", "Token": "of-the-body"}"#);
            assert_eq!(send(&app, r).await.status, 200, "{name}");
            assert_eq!(stored("h"), "of-the-request", "{name}");
            done(&app, SERVICE, r#"{"Name": "h", "Token": "of-the-body"}"#).await;
            assert_eq!(stored("h"), "", "{name}");
        }
        done(
            &app,
            &format!("{SERVICE}?token=of-the-request"),
            r#"{"Name": "h"}"#,
        )
        .await;
        assert_eq!(stored("h"), "of-the-request");
        let check = r#"{"Name": "c", "TTL": "1h", "Token": "of-the-body"}"#;
        done(&app, &format!("{CHECK}?token=of-the-request"), check).await;
        for path in ["services", "service/h", "checks", "health/service/name/h"] {
            let a = get(&app, &format!("/v1/agent/{path}")).await;
            assert!(!a.text().contains("of-the-"), "{path}");
        }
    });
}

// req: API-001
#[test]
fn self_counts_the_services_and_checks() {
    on_agent("", async |app, _| {
        done(
            &app,
            SERVICE,
            json!({"Name": "a", "Checks": [{"TTL": "1h"}, {"TTL": "1h"}]}),
        )
        .await;
        done(&app, SERVICE, json!({"Name": "b"})).await;
        done(&app, "/v1/agent/maintenance?enable=true", "").await;
        let check = json!({"Name": "c", "TCP": "h:1", "Interval": "1h"});
        done(&app, CHECK, check).await;
        let own = json_of(&app, "/v1/agent/self").await;
        let want =
            json!({"check_monitors": "1", "check_ttls": "2", "checks": "4", "services": "2"});
        assert_eq!(own["Stats"]["agent"], want);
    });
}

// req: API-001 (review of M9 Task 9, C1)
#[test]
fn a_long_name_with_many_checks_is_refused_at_once() {
    on_agent("", async |app, _| {
        // More are "too many values": 65 536 fields (ruling M5-Q51).
        let checks = vec![json!({"TTL": "1s"}); 1_500];
        let body = json!({"Name": "n".repeat(64_000), "Checks": checks});
        let want = "the name of the service has 64000 bytes, at most 512 are allowed";
        assert_eq!(put(&app, SERVICE, body).await, (400, want.to_owned()));
    });
}

// req: API-001 (review of M9 Task 9, Minor 1)
#[test]
fn a_control_character_counts_as_it_is_written() {
    on_agent("", async |app, _| {
        for i in 0..2 {
            let check =
                json!({"Name": format!("c{i}"), "TTL": "1h", "Notes": "\u{1}".repeat(70 << 10)});
            done(&app, CHECK, check).await;
        }
        for i in 0..100 {
            done(&app, SERVICE, json!({"Name": "a", "ID": format!("a{i}")})).await;
        }
        // 14 MB of notes, but 84 MB of JSON.
        let (status, text) = shown(&get(&app, "/v1/agent/health/service/name/a").await);
        assert_eq!(status, 500);
        assert!(text.contains("the most is 67108864"), "{}", text.len());
    });
}

// req: API-001
#[test]
fn an_answer_with_the_checks_of_the_node_for_each_instance_has_a_bound() {
    on_agent("", async |app, _| {
        let notes = "n".repeat(450 << 10);
        for i in 0..8 {
            let check = json!({"Name": format!("c{i}"), "TTL": "1h", "Notes": notes});
            done(&app, CHECK, check).await;
        }
        for i in 0..20 {
            done(&app, SERVICE, json!({"Name": "a", "ID": format!("a{i}")})).await;
        }
        let path = "/v1/agent/health/service/name/a";
        let (status, text) = shown(&get(&app, path).await);
        assert_eq!(status, 500);
        assert!(text.contains("the most is 67108864"), "{}", text.len());
        assert_eq!(
            get(&app, &format!("{path}?format=text")).await.text(),
            "critical"
        );
        let one = get(&app, "/v1/agent/health/service/id/a7").await;
        assert_eq!(one.status, 503);
        assert_eq!(one.json()["Checks"].as_array().unwrap().len(), 8);
    });
}

// req: CHK-001, SEC-005 (ruling M11-Q10)
#[test]
fn scripts_over_http_are_answered_as_recorded() {
    let text = std::fs::read_to_string(file("fixtures/server/m11/logs/c2off-1.txt")).unwrap();
    for (section, hcl) in [
        ("none", ""),
        ("local", "enable_local_script_checks = true"),
        ("all", "enable_script_checks = true"),
    ] {
        let rows = text.split(" ## ").find(|s| s.starts_with(section)).unwrap();
        let rows: Vec<_> = rows.lines().map(str::to_owned).collect();
        on_agent(hcl, async move |app, _| {
            let mut seen = 0;
            for row in rows {
                let Some((call, answer)) = row.split_once(" -> ") else {
                    continue;
                };
                let body = &call[call.find('{').unwrap()..];
                let of_service = body.contains("\"Check\"") || body.contains("\"Checks\"");
                let path = if of_service { SERVICE } else { CHECK };
                let (code, text) = put(&app, path, body).await;
                let got = format!("{code} {text}");
                assert_eq!(got.trim_end(), answer.trim_end(), "{row}");
                seen += 1;
            }
            assert_eq!(seen, 12);
        });
    }
}

// req: API-001
#[test]
fn an_api_without_an_agent_says_so() {
    on_server("", async |app| {
        for (method, path) in [
            ("GET", "/v1/agent/services"),
            ("GET", "/v1/agent/service/a"),
            ("GET", "/v1/agent/health/service/id/a"),
            ("PUT", "/v1/agent/maintenance?enable=true"),
        ] {
            let got = shown(&send(&app, request(method, path)).await);
            let want = "unsu: this API has no agent of its own";
            assert_eq!(got, (500, want.to_owned()), "{path}");
        }
    });
}
