//! The routes of the operator (http-api.md §7.3, §7.4, §9.14, §9.18, §9.26).
#![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only crate

mod common;

use std::collections::BTreeSet;
use std::time::Duration;

use axum::Router;
use common::support::{self, Cluster, NodeOpts, addr, node_id, wait_until};
use common::{
    Answer, Host, assert_answer, assert_steps, cut, get, on_server, on_three, recorded, register,
    request, same, send, send_body,
};
use regex::Regex;
use serde_json::{Value, json};

const RAFT: &str = "/v1/operator/raft/configuration";
const PEER: &str = "/v1/operator/raft/peer";
const TRANSFER: &str = "/v1/operator/raft/transfer-leader";
const CONFIG: &str = "/v1/operator/autopilot/configuration";
const HEALTH: &str = "/v1/operator/autopilot/health";
const STATE: &str = "/v1/operator/autopilot/state";

/// Runs `test` with `n` servers that have gossip pools, which autopilot needs, and the leader,
/// once it has written autopilot's configuration.
fn on_nodes<T: Future<Output = ()> + 'static>(
    n: usize,
    test: impl FnOnce(Cluster, usize, Host) -> T + 'static,
) {
    let hcl = "datacenter = \"unsu-ref\"\n";
    let mut sim = support::sim(120);
    let opts = NodeOpts {
        n,
        hcl: hcl.into(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let driver = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let host = Host::new(&c, leader, hcl);
        let reader = host.server.reader();
        wait_until("autopilot's configuration", || {
            reader.snapshot().autopilot_config().is_some()
        })
        .await?;
        test(c, leader, host).await;
        Ok(())
    });
    driver.run(&mut sim);
}

/// The first answer to `path` that `is_it` takes, asked for every 100 ms and at most 60 s.
async fn until(app: &Router, path: &str, is_it: impl Fn(&Answer) -> bool) -> Answer {
    for _ in 0..600 {
        let a = get(app, path).await;
        if is_it(&a) {
            return a;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    unreachable!("{path} does not get there");
}

async fn ask(app: &Router, method: &str, path: &str) -> (u16, String) {
    let a = send(app, request(method, path)).await;
    (a.status.as_u16(), a.text().to_owned())
}

/// `PUT` of autopilot's configuration, with a query.
async fn put(app: &Router, query: &str, body: &str) -> (u16, String) {
    let a = send_body(app, "PUT", &format!("{CONFIG}{query}"), body.to_owned()).await;
    (a.status.as_u16(), a.text().to_owned())
}

/// Autopilot's configuration without its indexes, and `ModifyIndex`.
async fn config(app: &Router) -> (Value, u64) {
    let mut config = get(app, CONFIG).await.json();
    let config = config.as_object_mut().unwrap();
    config.remove("CreateIndex").unwrap();
    let index = config.remove("ModifyIndex").unwrap().as_u64().unwrap();
    (Value::Object(config.clone()), index)
}

fn keys(object: &Value) -> BTreeSet<&str> {
    let object = object.as_object().unwrap();
    object.keys().map(String::as_str).collect()
}

fn refused(status: u16, text: &str) -> (u16, String) {
    (status, text.to_owned())
}

/// The ID of host `i` of three.
fn id(i: usize) -> String {
    uuid::Uuid::from_u128(node_id(i, 3)).to_string()
}

// req: API-001, API-004
#[test]
fn raft_configuration() {
    on_three("", async |t| {
        let steps = [
            "configuration",
            "configuration-stale",
            "configuration-dc-unknown",
            "configuration-post",
        ];
        assert_steps(&t.leader.app, "operator-raft", &steps).await;
        // http-api.md §7.3
        for (query, answering) in [("", t.numbers[0]), ("?stale", t.numbers[1])] {
            let a = get(&t.follower.app, &format!("{RAFT}{query}")).await;
            let own = a.headers.keys().map(|name| name.as_str().to_owned());
            let own: Vec<_> = own.filter(|name| name.starts_with("x-consul-")).collect();
            assert_eq!(own, ["x-consul-default-acl-policy"]);
            let answer = a.json();
            assert_eq!(answer["Index"], 0);
            let servers = answer["Servers"].as_array().unwrap();
            assert_eq!(servers.len(), 3);
            for server in servers {
                let known = [
                    "Address",
                    "ID",
                    "LastIndex",
                    "Leader",
                    "Node",
                    "ProtocolVersion",
                    "Voter",
                ];
                assert_eq!(keys(server), BTreeSet::from(known));
                // Without gossip only the server that answers has a name.
                let answers = server["ID"] == id(answering);
                assert_eq!(server["Node"] == "node-1", answers, "{query}: {server}");
                assert_eq!(server["Leader"], server["ID"] == id(t.numbers[0]));
            }
        }
        let got = ask(&t.leader.app, "GET", &format!("{RAFT}?index=abc")).await;
        assert_eq!(got, refused(400, "Invalid index"));
    });
}

// req: API-001, API-004
#[test]
fn raft_configuration_names_every_server() {
    on_nodes(3, async |c, leader, host| {
        let other = c.all().into_iter().find(|i| *i != leader).unwrap();
        let follower = Host::new(&c, other, "datacenter = \"unsu-ref\"\n").app;
        // http-api.md §7.3: `Node`, by the ID.
        let names = |a: &Answer| {
            let servers = a.json()["Servers"].as_array().unwrap().clone();
            let names = servers.iter().map(|s| (s["ID"].clone(), s["Node"].clone()));
            names.collect::<Vec<_>>()
        };
        let all = |a: &Answer| {
            let known = |i| {
                (
                    json!(support::node_uuid(i).to_string()),
                    json!(support::host(i)),
                )
            };
            let names = names(a);
            names.len() == 3 && c.all().into_iter().all(|i| names.contains(&known(i)))
        };
        let stale = format!("{RAFT}?stale");
        for (app, path) in [(&host.app, RAFT), (&follower, RAFT), (&follower, &*stale)] {
            until(app, path, all).await;
        }
        // A dead server, which one looks for here, keeps its name.
        let off = r#"{"CleanupDeadServers":false}"#;
        assert_eq!(put(&follower, "", off).await, refused(200, "true"));
        assert_eq!(config(&host.app).await.0["CleanupDeadServers"], false);
        let dead = c.all().into_iter().find(|i| ![leader, other].contains(i));
        c.crash(dead.unwrap());
        until(&host.app, HEALTH, |a| a.text().contains("failed")).await;
        assert!(all(&get(&host.app, RAFT).await));
    });
}

// req: API-001, API-004, API-006
#[test]
fn raft_peer() {
    on_three("", async |t| {
        let app = &t.leader.app;
        let steps = [
            "peer-no-selector",
            "peer-both-selectors",
            "peer-unknown-id",
            "peer-unknown-address",
            "peer-get",
        ];
        assert_steps(app, "operator-raft", &steps).await;
        let a = get(app, PEER).await;
        assert_eq!(a.header("allow"), Some("OPTIONS,DELETE"));
        // http-api.md §9.26
        let both = "Must specify only one of ?id or ?address";
        for (query, status, text) in [
            (
                "?id=",
                500,
                r#"id "" was not found in the Raft configuration"#,
            ),
            (
                "?id",
                500,
                r#"id "" was not found in the Raft configuration"#,
            ),
            (
                "?address=",
                500,
                r#"address "" was not found in the Raft configuration"#,
            ),
            ("?id=&address=", 400, both),
            ("?id=nope&address=", 400, both),
            ("?id=&address=192.0.2.1:8300", 400, both),
            ("?id=nope&dc=nope", 500, "No path to datacenter"),
        ] {
            let got = ask(app, "DELETE", &format!("{PEER}{query}")).await;
            assert_eq!(got, refused(status, text), "{query}");
        }
        let gone = addr(t.numbers[2]);
        let path = format!("{PEER}?address={gone}");
        // Through the server that does not lead, which stays.
        let a = send(&t.follower.app, request("DELETE", &path)).await;
        assert_eq!((a.status.as_u16(), a.text()), (200, ""));
        let kind = Some("application/json; charset=utf-8");
        assert_eq!(a.header("content-type"), kind);
        let left = get(app, RAFT).await.json();
        let left = left["Servers"].as_array().unwrap().iter();
        let left: Vec<_> = left.map(|s| s["Address"].clone()).collect();
        assert!(left.len() == 2 && !left.contains(&json!(gone)), "{left:?}");
    });
}

/// Each host of the simulation has a clock of its own, which starts when the host is made. Here the
/// caller's is far ahead of the leader's, as it is by chance on a busy machine.
// req: API-001
#[test]
fn transfer_leader_from_a_clock_that_is_ahead() {
    let mut sim = support::sim(120);
    let c = common::cluster(&mut sim, 3, common::DC);
    std::thread::sleep(Duration::from_millis(200)); // Real time: the clocks start at it.
    let driver = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        let host = Host::new(&c, leader, common::DC);
        let got = ask(&host.app, "POST", TRANSFER).await;
        assert_eq!(got, (200, r#"{"Success":true}"#.to_owned()));
        Ok(())
    });
    driver.run(&mut sim);
}

// req: API-001, API-004, API-006
#[test]
fn transfer_leader() {
    on_three("", async |t| {
        let apps = [&t.leader.app, &t.follower.app];
        for app in apps {
            let steps = [
                "transfer-leader-unknown",
                "transfer-leader-get",
                "transfer-leader-put",
            ];
            assert_steps(app, "operator-raft", &steps).await;
            let a = get(app, TRANSFER).await;
            assert_eq!(a.header("allow"), Some("OPTIONS,POST"));
        }
        let c = &t.cluster;
        let mut leader = t.numbers[0];
        // http-api.md §7.3, §9.26. On the server that leads first, and through another.
        for (i, query) in [
            "",
            "?id=FOLLOWER",
            "?id=",
            "?id",
            "?address=192.0.2.1:8300",
            "?dc=nope",
        ]
        .into_iter()
        .enumerate()
        {
            let app = apps[i % 2];
            // Which other server then leads is open (ruling M4c-Q139).
            let query = query.replace("FOLLOWER", &id(leader % 3 + 1));
            let itself = format!("{TRANSFER}?id={}", id(leader));
            let got = ask(app, "POST", &itself).await;
            assert_eq!(got, refused(500, "cannot transfer leadership to itself"));
            let a = send(app, request("POST", &format!("{TRANSFER}{query}"))).await;
            assert_eq!((a.status.as_u16(), a.text()), (200, r#"{"Success":true}"#));
            assert_eq!(a.header("content-type"), Some("application/json"));
            let old = leader;
            leader = c.wait_leader(&c.all()).await.unwrap();
            assert_ne!(leader, old, "{query}");
            let to = addr(leader);
            wait_until("all to know the leader", || {
                let knows = |i| c.server(i).unwrap().leader_addr() == Some(to.clone());
                c.all().into_iter().all(knows)
            })
            .await
            .unwrap();
        }
    });
}

/// A line of the logs `w2` and `f9`: the query, the body, the status, the text and, after a `;`,
/// what was read afterwards.
fn put_lines(log: &str) -> Vec<(String, String, u16, String, String)> {
    let line = Regex::new(
        r#"^  (?:PUT /v1/operator/autopilot/configuration(\?\S*)? )?(.*): (\d{3}) (?:'([^']*)'|"([^"]*)")(?:; (.*))?$"#,
    )
    .unwrap();
    let mut is_ours = false;
    let mut lines = Vec::new();
    for text in log.lines() {
        if let Some(route) = text.strip_prefix("== ") {
            is_ours = route == format!("PUT {CONFIG}");
        } else if is_ours {
            let found = line.captures(text).unwrap();
            let part = |i| found.get(i).map_or("", |m| m.as_str()).to_owned();
            let status = part(3).parse().unwrap();
            lines.push((part(1), part(2), status, part(4) + &part(5), part(6)));
        }
    }
    lines
}

// req: API-004, API-006
#[test]
fn autopilot_put() {
    on_server("", async |app| {
        let logs = [
            include_str!("../../../fixtures/api/server-agent/logs/w2-1.txt"),
            include_str!("../../../fixtures/api/server-agent/logs/f9-1.txt"),
        ];
        let lines: Vec<_> = logs.into_iter().flat_map(put_lines).collect();
        assert_eq!(lines.len(), 39);
        for (query, body, status, text, after) in lines {
            assert_eq!(put(&app, &query, &body).await, (status, text), "{body}");
            let (config, _) = config(&app).await;
            for pair in after.split(", ").filter(|pair| !pair.is_empty()) {
                let (key, want) = pair.split_once(' ').unwrap();
                assert_eq!(config[key].to_string(), want, "{body}: {key}");
            }
        }
        // http-api.md §9.23
        let a = send_body(&app, "PUT", CONFIG, cut("{")).await;
        let text = "Error parsing autopilot config: unexpected EOF";
        assert_eq!((a.status.as_u16(), a.text()), (400, text));
        for (len, status) in [(524_288, 200), (524_289, 413)] {
            let body = "{}".to_owned() + &" ".repeat(len - 2);
            assert_eq!(put(&app, "", &body).await.0, status);
        }
    });
}

// req: API-004
#[test]
fn autopilot_put_replaces() {
    on_nodes(1, async |_, _, host| {
        let app = &host.app;
        let steps = ["configuration-default", "configuration-stale"];
        assert_steps(app, "operator-autopilot", &steps).await;
        let (defaults, _) = config(app).await;
        // http-api.md §9.14, §9.26
        for (body, change) in [
            (r#"{"CleanupDeadServers":true}"#, json!({})),
            ("{}", json!({})),
            ("null", json!({})),
            (
                r#"{"CleanupDeadServers":null,"MaxTrailingLogs":null,"MinQuorum":null,
                    "RedundancyZoneTag":null,"DisableUpgradeMigration":null}"#,
                json!({}),
            ),
            (
                r#"{"LastContactThreshold":null,"ServerStabilizationTime":null}"#,
                json!({ "LastContactThreshold": "0s", "ServerStabilizationTime": "0s" }),
            ),
            (
                r#"{"LastContactThreshold":5,"ServerStabilizationTime":"90s"}"#,
                json!({ "LastContactThreshold": "5ns", "ServerStabilizationTime": "1m30s" }),
            ),
            // Of a key that comes twice the last value counts.
            (
                r#"{"LastContactThreshold":"1s","lastcontactthreshold":"2s"}"#,
                json!({ "LastContactThreshold": "2s" }),
            ),
            (
                r#"{"LastContactThreshold":"1s","LastContactThreshold":null}"#,
                json!({ "LastContactThreshold": "0s" }),
            ),
        ] {
            assert_answer(app, &recorded("operator-autopilot", "put-config")).await;
            assert_ne!(config(app).await.0, defaults);
            assert_eq!(put(app, "", body).await, refused(200, "true"), "{body}");
            let mut want = defaults.clone();
            let change = change.as_object().unwrap().clone();
            want.as_object_mut().unwrap().extend(change);
            assert_eq!(config(app).await.0, want, "{body}");
        }
        // A fault in a value that a later one replaces.
        let got = put(
            app,
            "",
            r#"{"LastContactThreshold":"x","LastContactThreshold":"1s"}"#,
        );
        let text = r#"Error parsing autopilot config: time: invalid duration "x""#;
        assert_eq!(got.await, refused(400, text));

        // What a `GET` answers can be sent back; its indexes count for nothing.
        assert_answer(app, &recorded("operator-autopilot", "put-config")).await;
        let before = get(app, CONFIG).await;
        assert_eq!(put(app, "", before.text()).await, refused(200, "true"));
        let mut sent = before.json();
        sent["CreateIndex"] = 99_999.into();
        sent["ModifyIndex"] = 99_999.into();
        let got = put(app, "", &sent.to_string()).await;
        assert_eq!(got, refused(200, "true"));
        let after = get(app, CONFIG).await.json();
        let before = before.json();
        assert_eq!(after["CreateIndex"], before["CreateIndex"]);
        let index = |config: &Value| config["ModifyIndex"].as_u64().unwrap();
        assert!(index(&before) < index(&after) && index(&after) < 99_999);
        assert_eq!(after["UpgradeVersionTag"], "build");
    });
}

// req: API-004, API-006
#[test]
fn autopilot_cas() {
    on_nodes(1, async |_, _, host| {
        let app = &host.app;
        let first = config(app).await.1.to_string();
        let step = |name| recorded("operator-autopilot", name);
        assert_answer(app, &step("put-config")).await;
        let written = config(app).await;
        let steps = [
            "configuration-written",
            "put-cas-zero",
            "put-bad-cas",
            "put-bad-duration",
            "put-bad-json",
            "put-dc-unknown",
            "configuration-post",
        ];
        assert_steps(app, "operator-autopilot", &steps).await;
        assert_answer(app, &step("put-cas-stale").with("mi", &first)).await;
        assert_eq!(config(app).await, written);

        // http-api.md §9.26: of two faults the first of size, JSON, `cas` and datacenter.
        let large = "x".repeat(524_289);
        let no_cas = "Error parsing cas value: strconv.ParseUint: parsing";
        for (query, body, status, text) in [
            (
                "",
                &*large,
                413,
                "Request body too large, max size: 524288 bytes".to_owned(),
            ),
            (
                "?cas=abc",
                r#"{"Nope":1}"#,
                400,
                r#"Error parsing autopilot config: json: unknown field "Nope""#.to_owned(),
            ),
            (
                "?cas=abc&dc=nope",
                "{}",
                400,
                format!(r#"{no_cas} "abc": invalid syntax"#),
            ),
            (
                "?cas=",
                "{}",
                400,
                format!(r#"{no_cas} "": invalid syntax"#),
            ),
        ] {
            assert_eq!(put(app, query, body).await, (status, text), "{query}");
        }
        assert_eq!(config(app).await, written);

        let current = written.1.to_string();
        assert_answer(app, &step("put-cas-current").with("mi2", &current)).await;
        assert!(config(app).await.1 > written.1);
        let steps = ["configuration-after-cas", "put-empty-object"];
        assert_steps(app, "operator-autopilot", &steps).await;
    });
}

/// `FailureTolerance` and `OptimisticFailureTolerance` of the state.
fn tolerance(state: &Value) -> [u64; 2] {
    let both = ["FailureTolerance", "OptimisticFailureTolerance"];
    both.map(|key| state[key].as_u64().unwrap())
}

// req: API-001, API-004
#[test]
fn autopilot_health() {
    on_nodes(3, async |c, leader, host| {
        let app = &host.app;
        let is_healthy = |a: &Answer| a.json()["FailureTolerance"] == 1;
        let healthy = until(app, HEALTH, is_healthy).await.json();
        let steps = ["health", "health-dc-unknown", "health-post"];
        assert_steps(app, "operator-autopilot-health", &steps).await;
        // http-api.md §7.4
        let known = [
            "Address",
            "Healthy",
            "ID",
            "LastContact",
            "LastIndex",
            "LastTerm",
            "Leader",
            "Name",
            "SerfStatus",
            "StableSince",
            "Version",
            "Voter",
        ];
        let entry = |health: &Value, i: usize| {
            let mut servers = health["Servers"].as_array().unwrap().iter();
            let id = support::node_uuid(i).to_string();
            let server = servers.find(|s| s["ID"] == id).unwrap().clone();
            assert_eq!(keys(&server), BTreeSet::from(known));
            server
        };
        for i in c.all() {
            let server = entry(&healthy, i);
            assert_eq!(server["SerfStatus"], "alive");
            assert_eq!(server["Leader"], i == leader);
            assert!(server["LastContact"].as_str().unwrap().ends_with('s'));
        }
        assert_eq!(entry(&healthy, leader)["LastContact"], "0s");

        // http-api.md §9.26: one of three dead.
        let off = r#"{"CleanupDeadServers":false}"#;
        assert_eq!(put(app, "", off).await, refused(200, "true"));
        let dead = c.all().into_iter().find(|i| *i != leader).unwrap();
        c.crash(dead);
        let failed = |a: &Answer| entry(&a.json(), dead)["SerfStatus"] == "failed";
        let a = until(app, HEALTH, failed).await;
        assert_eq!(a.status, 429);
        assert_eq!(a.header("content-type"), Some("application/json"));
        let health = a.json();
        assert_eq!(keys(&health), keys(&healthy));
        assert_eq!(health["Healthy"], false);
        assert_eq!(health["FailureTolerance"], 0);
        let a = get(app, STATE).await;
        assert_eq!(a.status, 200);
        let state = a.json();
        assert_eq!(tolerance(&state), [0, 0]);
        let server = &state["Servers"][support::node_uuid(dead).to_string()];
        assert_eq!(server["Status"], "voter");
        assert_eq!(server["NodeStatus"], "failed");
    });
}

// req: API-001, API-004
#[test]
fn autopilot_state() {
    on_nodes(3, async |c, leader, host| {
        let app = &host.app;
        let is_healthy = |a: &Answer| a.json()["Healthy"] == true;
        let state = until(app, STATE, is_healthy).await.json();
        let steps = ["state-dc-unknown", "state-put"];
        assert_steps(app, "operator-autopilot", &steps).await;
        // The step `state`, whose servers have the same IDs.
        let steps = include_str!("../../../fixtures/api/recorded-server/operator-autopilot.json");
        let steps: Value = serde_json::from_str(steps).unwrap();
        let mut steps = steps["steps"].as_array().unwrap().iter();
        let step = steps.find(|s| s["name"] == "state").unwrap();
        let mut want = step["response"]["body"].clone();
        for i in c.all() {
            let id = support::node_uuid(i).to_string();
            let known = &mut want["Servers"][&id];
            let ip = turmoil::lookup(support::host(i));
            known["Address"] = format!("{ip}:8300").into();
            known["Name"] = support::host(i).into();
            let server = &state["Servers"][&id];
            let status = if i == leader { "leader" } else { "voter" };
            assert_eq!(server["Status"], status);
            assert!(server["LastContact"].as_str().unwrap().ends_with('s'));
            assert!(server["StableSince"].is_string());
        }
        assert!(same(&want, &state), "{state}");
        assert_eq!(state["Leader"], support::node_uuid(leader).to_string());
        assert_eq!(state["Voters"].as_array().unwrap().len(), 3);
        assert_eq!(tolerance(&state), [1, 1]);
    });
}

// req: API-001, API-004
#[test]
fn parameters_as_recorded() {
    on_server("", async |app| {
        let peer = format!("{PEER}?id=nope");
        let transfer = format!("{TRANSFER}?id=nope");
        let no_peer = r#"id "nope" was not found in the Raft configuration"#;
        let no_server = "Could not find address for server id nope";
        let partition = "Invalid query parameter: \"partition\" - Partitions are a Consul \
                         Enterprise feature";
        // http-api.md §9.18, §9.26; `fixtures/api/server-agent/logs/w20-1.txt`, `w23-1.txt`
        for params in [
            "ns=x",
            "ns=default",
            "partition=x",
            "ns=x&partition=x",
            "partition=",
        ] {
            for (path, usual) in [(RAFT, 200), (CONFIG, 200), (HEALTH, 429), (STATE, 200)] {
                let got = ask(&app, "GET", &format!("{path}?{params}")).await;
                assert_eq!(got.0, usual, "{path} {params}: {}", got.1);
            }
            let got = put(&app, &format!("?{params}"), "{}").await;
            assert_eq!(got, refused(200, "true"), "{params}");
            let got = ask(&app, "DELETE", &format!("{peer}&{params}")).await;
            assert_eq!(got, refused(500, no_peer), "{params}");
            let got = ask(&app, "POST", &format!("{transfer}&{params}")).await;
            let want = if params.contains("partition=x") {
                refused(400, partition)
            } else {
                refused(500, no_server)
            };
            assert_eq!(got, want, "{params}");
        }
        for path in [RAFT, CONFIG, HEALTH, STATE] {
            let got = ask(&app, "GET", &format!("{path}?index=abc")).await;
            assert_eq!(got, refused(400, "Invalid index"), "{path}");
        }
        for params in ["index=abc", "wait=abc", "max_stale=abc", "stale&consistent"] {
            let got = put(&app, &format!("?{params}"), "{}").await;
            assert_eq!(got, refused(200, "true"), "{params}");
            let got = ask(&app, "DELETE", &format!("{peer}&{params}")).await;
            assert_eq!(got, refused(500, no_peer), "{params}");
            let got = ask(&app, "POST", &format!("{transfer}&{params}")).await;
            assert_eq!(got, refused(500, no_server), "{params}");
        }
        let got = ask(&app, "DELETE", &format!("{peer}&dc=nope")).await;
        assert_eq!(got, refused(500, "No path to datacenter"));
        let got = ask(&app, "POST", &format!("{transfer}&dc=nope")).await;
        assert_eq!(got, refused(500, no_server));
        let got = ask(&app, "POST", &format!("{TRANSFER}?id=%20")).await;
        assert_eq!(got, refused(500, "Could not find address for server id  "));
    });
}

/// The requests to `operator/usage`, `features`, `feature` and `utilization` that `who` was sent.
fn sent(who: &str) -> Vec<Recorded> {
    const LOG: &str = include_str!("../../../fixtures/server/m13/logs/e2routes-1.txt");
    let line = Regex::new(
        r"(?m)^ *[0-9.]+ (s1|c1): (\w+) (/v1/operator/(?:usage|features?|utilization)\S*)(.*?) -> (\d+) (\{.*?\}); [0-9.]+ s; '(.*)'$",
    );
    let all = line.unwrap();
    let all = all.captures_iter(LOG).filter(|c| &c[1] == who);
    all.map(|c| Recorded {
        method: c[2].into(),
        path: c[3].into(),
        sent: c[4].trim().trim_matches('"').into(),
        status: c[5].parse().unwrap(),
        headers: serde_json::from_str(&c[6]).unwrap(),
        // The recorder cut a long one.
        body: c[7]
            .split_once('\u{2026}')
            .map_or(&c[7], |(start, _)| start)
            .into(),
    })
    .collect()
}

struct Recorded {
    method: String,
    path: String,
    sent: String,
    status: u16,
    headers: Value,
    body: String,
}

/// `text` without the numbers that differ from run to run.
fn without_indexes(text: &str) -> String {
    let index = Regex::new(r#""(PolicyIndex|StatusIndex|Index|LastContact)":\d*"#).unwrap();
    index.replace_all(text, "$1").into_owned()
}

// req: API-001, CLI-001
#[test]
fn usage_and_gates_as_recorded() {
    on_nodes(1, async |c, leader, host| {
        for node in ["c1", "c2", "c3"] {
            register(
                &host.server,
                json!({ "Node": node, "Address": "192.0.2.9" }),
            )
            .await;
        }
        let reader = host.server.reader();
        // With its own, which has the service `consul`.
        let four = || {
            let now = reader.snapshot();
            (now.nodes().count(), now.instances().count()) == (4, 1)
        };
        wait_until("four nodes", four).await.unwrap();
        let client = Host::client(&c, leader, &[leader], "datacenter = \"unsu-ref\"\n");
        let apps = [("s1", host.app.clone()), ("c1", client.app)];
        let index = Regex::new("cas=(25|30)$").unwrap();
        let cut = Regex::new(r#","[^":]*$"#).unwrap();
        for (who, app) in apps {
            let all = sent(who);
            assert_eq!(all.len(), 30, "{who}");
            for r in all {
                let what = format!("{who} {} {} {}", r.method, r.path, r.sent);
                // The index of that run.
                let now = get(&host.app, "/v1/operator/features").await.index();
                let path = index.replace(&r.path, format!("cas={now}"));
                let got = send_body(&app, &r.method, &path, r.sent.clone()).await;
                assert_eq!(got.status.as_u16(), r.status, "{what}: {}", got.text());
                for (name, want) in r.headers.as_object().unwrap() {
                    let got = got.header(name);
                    match &**name {
                        // Of the recorder.
                        "Connection" => {}
                        "X-Consul-Index" | "X-Consul-Lastcontact" => {
                            assert!(got.is_some(), "{what}: {name}");
                        }
                        _ => assert_eq!(got, want.as_str(), "{what}: {name}"),
                    }
                }
                let has = |name: &str| r.headers.get(name).is_some();
                for name in ["X-Consul-Index", "X-Consul-Effective-Consistency", "Allow"] {
                    assert_eq!(got.header(name).is_some(), has(name), "{what}: {name}");
                }
                let text = without_indexes(got.text());
                let text = text.replace("unsu-ref", "dc1");
                let want = without_indexes(&r.body);
                // Of a cut body only the last, half key is open.
                let want = cut.replace(&want, "");
                assert!(text.starts_with(&*want), "{what}:\n{text}\n{want}");
                let whole = !r.body.starts_with("{\"Applied");
                assert!(!whole || text == want, "{what}:\n{text}\n{want}");
            }
        }
    });
}

// req: API-001
#[test]
fn a_gate_beside_an_older_server_is_a_503() {
    on_three("", async |t| {
        // Servers without gossip: nobody knows the version of the others.
        let path = "/v1/operator/feature/localized-dns";
        for (app, prefix) in [
            (&t.leader.app, ""),
            (&t.follower.app, "rpc error making call: "),
        ] {
            let got = send_body(app, "PUT", path, "{\"Enabled\":true}").await;
            assert_eq!(got.status.as_u16(), 503);
            let want = format!("{prefix}{}", unsu_rpc::GATES_NEED_ONE_VERSION);
            assert_eq!(got.text(), want);
            assert_eq!(got.header("x-consul-index"), None);
        }
    });
}
