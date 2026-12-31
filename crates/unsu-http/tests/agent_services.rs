//! The agent's services, checks, health and maintenance (agent.md §4; rulings M9-Q10, Q11, Q14).
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)] // test-only crate

mod common;

use std::path::Path;

use axum::Router;
use common::{Answer, assert_answer, get, on_agent, on_server, recorded, request, send, send_body};
use kiyome_xtask::fixtures::Scenario;
use regex::Regex;
use serde_json::{Value, json};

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
    } else if call.status == 200 && (has("\"HTTP\": ") || has("\"TCP\": ")) {
        // Until the scheduler is there (M11, Task 6).
        Some((400, "check \""))
    } else if ["/v1/agent/check/pass/t", "/v1/agent/check/update/t"].contains(&&*call.path) {
        // This check was one of them.
        Some((404, "Unknown check ID \"t\""))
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
            // Its check is one of TCP. ruling: M9-Q11
            if sent.is_empty() || case.contains("\"TCP\"") {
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
        assert_eq!(seen, 17);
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

// ruling: M9-Q10
// req: API-001
#[test]
fn the_content_hash_is_that_of_the_service() {
    on_agent("", async |app, _| {
        let hash = async || {
            // It answers at once, whatever the hash asked for.
            let a = get(&app, "/v1/agent/service/a?hash=0000000000000000&wait=5m").await;
            let hash = a.json()["ContentHash"].as_str().unwrap().to_owned();
            assert_eq!(a.header("x-consul-contenthash"), Some(&*hash));
            assert!(
                hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
                "{hash}"
            );
            hash
        };
        let of = json!({"Name": "a", "Port": 1, "Check": {"TTL": "1h"}});
        done(&app, SERVICE, &of).await;
        let first = hash().await;
        done(&app, "/v1/agent/check/pass/service:a", "").await;
        done(&app, SERVICE, &of).await;
        assert_eq!(hash().await, first);
        done(&app, SERVICE, json!({"Name": "a", "Port": 2})).await;
        assert_ne!(hash().await, first);
    });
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
        let own = json_of(&app, "/v1/agent/self").await;
        let want =
            json!({"check_monitors": "0", "check_ttls": "2", "checks": "3", "services": "2"});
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
                if answer.starts_with("200") {
                    // Until the scheduler is there (M11, Task 6).
                    assert!(
                        got.contains("comes with a later version of unsu"),
                        "{row}: {got}"
                    );
                } else {
                    assert_eq!(got.trim_end(), answer.trim_end(), "{row}");
                }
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
