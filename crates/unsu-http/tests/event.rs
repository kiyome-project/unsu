//! `/v1/event/*` (`events.md` §2, agent-operations.md §3; rulings M14-Q2 and Q15).
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)] // test-only crate

mod common;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use common::support::{self, Cluster, NodeOpts};
use common::{get, own, send_body};
use kiyome_rpc::{TokioNet, TurmoilNet};
use serde_json::{Value, json};
use tokio::time::Instant;
use unsu_agent::{Agent, Client, Own, RedbStore};
use unsu_http::{Api, router};
use unsu_server::Gossip;

const HCL: &str = "datacenter = \"dc1\"\nnode_name = \"s1\"\n";

/// Runs `test` with the APIs of a server and of a client agent, which has no pool, and the first one.
fn on_both<T: Future<Output = ()> + 'static>(test: impl FnOnce([Router; 2], Api) -> T + 'static) {
    let mut sim = support::sim(120);
    let opts = NodeOpts {
        n: 1,
        hcl: "datacenter = \"dc1\"\n".into(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let server = common::Host::new(&c, 1, HCL).api;
        let server = server.with_own(own(&c, 1, HCL).await);
        let dir = tempfile::tempdir()?;
        let hcl = HCL.replace("s1", "c1");
        let config = support::config(dir.path(), "", &hcl);
        let client = Client::of(TurmoilNet, Arc::clone(&config), vec![support::addr(1)]);
        let env = support::env(2);
        let agent = Agent::start(
            client.clone().into(),
            Arc::new(RedbStore::open(dir.path())?),
            Vec::new(),
            (Arc::clone(&config), Own::new(&config, 7)),
            Gossip::default(),
            common::endless(&env),
            env,
        );
        let client = Api::new(client, config, Gossip::default()).with_own(agent.await.unwrap());
        test([router(server.clone()), router(client)], server).await;
        Ok(())
    });
    sim.run().unwrap();
}

/// `event` without what differs from run to run.
fn masked(mut event: Value) -> Value {
    assert_eq!(event["ID"].as_str().unwrap().len(), 36, "{event}");
    event["ID"] = json!("<id>");
    assert!(event["LTime"].is_u64());
    event["LTime"] = (event["LTime"] != 0).into();
    event
}

fn masked_all(events: &Value) -> Vec<Value> {
    let events = events.as_array().unwrap();
    events.iter().cloned().map(masked).collect()
}

/// A body as Python shows it, without the quotes.
fn unquoted(text: &str) -> &str {
    &text[1..text.len() - 1]
}

// req: EVT-001, API-001, API-003, API-005, API-007
#[test]
fn the_recorded_requests() {
    on_both(async |apps, _| {
        let mut asked = 0;
        for run in [1, 2] {
            let root = concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../fixtures/server/m13/logs"
            );
            let log = std::fs::read_to_string(format!("{root}/e2routes-{run}.txt")).unwrap();
            for (app, name) in apps.iter().zip(["s1", "c1"]) {
                let mine = log
                    .lines()
                    .filter_map(|l| l.split_once(&format!(" {name}: ")));
                let mine = mine.map(|(_, l)| l);
                for line in mine.filter(|l| l.contains("/v1/event/") || l.contains("an event `")) {
                    let (request, answer) = line.split_once(" -> ").unwrap();
                    let (status, rest) = answer.split_once(' ').unwrap();
                    let (method, path, body) = if let Some(n) = request
                        .strip_prefix("an event `size` with ")
                        .and_then(|l| l.strip_suffix(" bytes of payload"))
                    {
                        let body = "x".repeat(n.parse().unwrap());
                        ("PUT", "/v1/event/fire/size", body)
                    } else {
                        let mut words = request.splitn(3, ' ');
                        let mut word = || words.next().unwrap_or_default();
                        (word(), word(), word().trim_matches('"').to_owned())
                    };
                    let a = send_body(app, method, path, body).await;
                    assert_eq!(a.status.as_str(), status, "{line}: {}", a.text());
                    asked += 1;
                    let (head, body) = rest.rsplit_once("; ").unwrap_or(("", rest));
                    if let Some((head, _)) = head.split_once("}; ") {
                        let head: Value = serde_json::from_str(&format!("{head}}}")).unwrap();
                        for name in ["Content-Type", "Allow", "Location"] {
                            assert_eq!(a.header(name), head[name].as_str(), "{line}");
                        }
                        let policy = "X-Consul-Default-Acl-Policy";
                        assert_eq!(a.header(policy), head[policy].as_str(), "{line}");
                        let index = head.get("X-Consul-Index");
                        assert_eq!(a.header("x-consul-index").is_some(), index.is_some());
                        // A client of this test has no pool, so nothing is listed there.
                        if name == "s1" && index == Some(&json!("1")) && run == 1 {
                            assert_eq!(a.index(), 1, "{line}");
                        }
                    }
                    let is_list = method == "GET" && path.starts_with("/v1/event/list");
                    // The list grows from run to run and has what a client sent.
                    if is_list || !body.ends_with('\'') {
                        continue;
                    }
                    // The recorder cut it.
                    if body.starts_with("'{") && !body.ends_with("}'") {
                        assert_eq!(a.json()["Name"], "size");
                        continue;
                    }
                    match serde_json::from_str(unquoted(body)) {
                        Ok(want) => assert_eq!(masked(a.json()), masked(want), "{line}"),
                        Err(_) => assert_eq!(a.text(), unquoted(body), "{line}"),
                    }
                }
            }
        }
        assert_eq!(asked, 92);

        // What the server has of them: those without a filter, from both, by name on demand.
        let one = json!({"ID": "<id>", "Name": "one", "Payload": "cGF5bG9hZA==", "NodeFilter": "",
            "ServiceFilter": "", "TagFilter": "", "Version": 1, "LTime": true});
        let ones = get(&apps[0], "/v1/event/list?name=one").await.json();
        assert_eq!(masked_all(&ones), vec![one; 4]);
        let all = get(&apps[0], "/v1/event/list?node=c1&service=web").await;
        let names = all.json();
        let names: Vec<_> = names
            .as_array()
            .unwrap()
            .iter()
            .map(|e| &e["Name"])
            .collect();
        let round = ["one", "a/b", "a/b", "size", "size"];
        assert_eq!(names, round.repeat(4));
        let last = all.json().as_array().unwrap().last().unwrap()["ID"].clone();
        let hex = last.as_str().unwrap().replace('-', "");
        let half = |part: &str| u64::from_str_radix(part, 16).unwrap();
        assert_eq!(all.index(), half(&hex[..16]) ^ half(&hex[16..]));
    });
}

// req: EVT-001, API-004
#[test]
fn a_reader_waits_for_the_next_event() {
    on_both(async |[app, _], api| {
        let list = async |query: String| {
            let start = Instant::now();
            let a = get(&app, &format!("/v1/event/list?{query}")).await;
            (start.elapsed(), a)
        };
        for (query, why) in [
            ("index=x", "Invalid index"),
            ("index=-1", "Invalid index"),
            ("index=1&wait=x", "Invalid wait time"),
        ] {
            let (_, a) = list(query.to_owned()).await;
            assert_eq!((a.status.as_u16(), a.text()), (400, why), "{query}");
        }
        for name in ["first", "second"] {
            send_body(&app, "PUT", &format!("/v1/event/fire/{name}"), "").await;
        }
        // `LTime` counts from the first event; the pool gives it back a moment later.
        let current = loop {
            let (_, a) = list(String::new()).await;
            if a.json().as_array().unwrap().len() == 2 {
                break a.index();
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        let at_once = list(format!("index={}&wait=5s", current ^ 1)).await;
        assert!(at_once.0 < Duration::from_secs(1));
        let (waited, a) = list(format!("index={current}&wait=5s")).await;
        assert!((5..6).contains(&waited.as_secs()), "{waited:?}");
        assert_eq!(a.index(), current);

        let (reader, _) = tokio::join!(list(format!("index={current}&wait=60s")), async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            send_body(&app, "PUT", "/v1/event/fire/third", "x").await
        });
        assert!((2..4).contains(&reader.0.as_secs()), "{:?}", reader.0);
        assert_eq!(reader.1.json()[2]["Name"], "third");

        // ruling: M5-Q15
        let current = reader.1.index();
        let (reader, ()) = tokio::join!(list(format!("index={current}&wait=60s")), async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            api.stopping().cancel();
        });
        assert!((2..4).contains(&reader.0.as_secs()), "{:?}", reader.0);
        assert_eq!((reader.1.status.as_u16(), reader.1.index()), (200, current));
    });
}

// req: EVT-001, API-007 (agent.md §7)
#[tokio::test]
async fn without_a_server_only_the_list_is_there() {
    let dir = tempfile::tempdir().unwrap();
    let config = support::config(dir.path(), "", HCL);
    let client = Client::of(TokioNet, Arc::clone(&config), Vec::new());
    let env = support::env(1);
    let agent = Agent::start(
        client.clone().into(),
        Arc::new(RedbStore::open(dir.path()).unwrap()),
        Vec::new(),
        (Arc::clone(&config), Own::new(&config, 7)),
        Gossip::default(),
        common::endless(&env),
        env,
    );
    let api = Api::new(client, config, Gossip::default());
    let bare = router(api.clone());
    let app = router(api.with_own(agent.await.unwrap()));
    let a = send_body(&app, "PUT", "/v1/event/fire/x", "pay").await;
    assert_eq!(
        (a.status.as_u16(), a.text()),
        (500, "No known Consul servers")
    );
    let a = get(&app, "/v1/event/list").await;
    assert_eq!((a.status.as_u16(), a.text(), a.index()), (200, "[]", 1));
    // An API of a server alone.
    assert_eq!(get(&bare, "/v1/event/list").await.status, 500);
}
