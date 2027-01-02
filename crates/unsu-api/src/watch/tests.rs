use std::collections::VecDeque;
use std::fs;
use std::sync::Mutex;

use kiyome_core::{RandomIdGen, SystemClock, SystemRng};
use serde_json::json;
use tokio::sync::watch::{Receiver, channel};

use super::*;

const LOG: &str = "fixtures/server/m14/logs/f1watch-1.txt";

fn recorded(path: &str) -> String {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../../");
    fs::read_to_string(format!("{root}{path}")).expect(path)
}

fn parsed(params: Value) -> Result<(Watch, Vec<String>), String> {
    let Value::Object(params) = params else {
        panic!("no object: {params}")
    };
    Watch::parse(params)
}

fn of(params: Value) -> Watch {
    parsed(params).expect("a watch").0
}

// req: WCH-001 (`events.md` §3.5)
#[test]
fn the_recorded_definitions() {
    let log = recorded(LOG);
    let (mut refused, mut taken) = (0, Vec::new());
    for row in log.lines() {
        let Some((params, rest)) = row.split_once(": validate 0 '") else {
            continue;
        };
        let (_, rest) = rest.split_once("; reload ").expect("a code");
        let (code, text) = rest.split_once(' ').expect("a text");
        let text = text.trim_matches(['\'', '"']);
        // What the agent says about its handlers, and about types that it does not take.
        if text.contains("handler' ")
            || text.to_lowercase().contains("handler") && !text.contains("\"args\"")
        {
            if !text.contains("must be specified") {
                continue;
            }
        } else if text.contains("not allowed in agent config") {
            continue;
        }
        let params = params.split_once('{').expect("an object").1;
        let mut params: Map<String, Value> =
            serde_json::from_str(&format!("{{{params}")).expect(row);
        for name in ["args", "handler", "handler_type", "http_handler_config"] {
            params.remove(name);
        }
        let got = Watch::parse(params);
        if code == "200" {
            let (_, warnings) = got.expect(row);
            taken.extend(warnings);
        } else {
            let want = text.rsplit_once("}): ").expect(row).1;
            assert_eq!(got.err().as_deref(), Some(want), "{row}");
            refused += 1;
        }
    }
    assert_eq!(refused, 13);
    // unsu texts (ruling M14-Q6)
    assert_eq!(taken.len(), 2, "{taken:?}");
    assert!(taken[0].contains("\"odd\""), "{taken:?}");
    assert!(
        taken[1].starts_with("the filter cannot be read: "),
        "{taken:?}"
    );
}

// req: WCH-001, SEC-004
#[test]
fn a_definition_says_what_is_asked() {
    for (params, want) in [
        (json!({"type": "key", "key": "a b/c?"}), "/v1/kv/a%20b/c%3F"),
        (
            json!({"type": "key", "key": "a", "stale": true, "datacenter": "d&c"}),
            "/v1/kv/a?dc=d%26c&stale=",
        ),
        (
            json!({"type": "keyprefix", "prefix": "a/"}),
            "/v1/kv/a/?recurse=",
        ),
        (
            json!({"type": "services", "filter": "a == b"}),
            "/v1/catalog/services?filter=a%20%3D%3D%20b",
        ),
        (json!({"type": "nodes"}), "/v1/catalog/nodes"),
        (
            json!({"type": "service", "service": ["a/b"]}),
            "/v1/health/service/a%2Fb",
        ),
        (
            json!({"type": "service", "service": "a", "tag": "t", "passingonly": true}),
            "/v1/health/service/a?tag=t&passing=1",
        ),
        (
            json!({"type": "service", "service": "a", "tag": ["t", "u"]}),
            "/v1/health/service/a?tag=t&tag=u",
        ),
        (json!({"type": "checks"}), "/v1/health/state/any"),
        (
            json!({"type": "checks", "state": "critical"}),
            "/v1/health/state/critical",
        ),
        (
            json!({"type": "checks", "service": "a"}),
            "/v1/health/checks/a",
        ),
        (json!({"type": "event"}), "/v1/event/list"),
        (
            json!({"type": "event", "name": "x y"}),
            "/v1/event/list?name=x%20y",
        ),
        (
            json!({"type": "agent_service", "service_id": "a"}),
            "/v1/agent/service/a",
        ),
    ] {
        let (watch, warnings) = parsed(params).expect(want);
        assert_eq!((watch.request(""), warnings), (want.to_owned(), Vec::new()));
        let sign = if want.contains('?') { '&' } else { '?' };
        let name = if want.contains("/agent/") {
            "hash"
        } else {
            "index"
        };
        assert_eq!(
            watch.request("7"),
            format!("{want}{sign}{name}=7&wait=300s")
        );
    }
    // A fault names the parameter, not what stands there; the whole of a list, in order.
    for (params, want) in [
        (
            json!({"type": "key", "key": "a", "token": 5}),
            "Expecting token to be a string",
        ),
        (
            json!({"type": "nodes", "stale": "s3cr3t"}),
            "Expecting stale to be a boolean",
        ),
        (
            json!({"type": "service", "service": "a", "tag": ["s3cr3t", 5]}),
            "Expecting tag to be a string or a list of strings",
        ),
        (
            json!({"type": "service", "service": ["a", "b"]}),
            "Expecting service to be a string",
        ),
        (
            json!({"type": "event", "z": 1, "filter": "x", "b": 2}),
            "Invalid parameters: [b filter z]",
        ),
        (
            json!({"type": "agent_service"}),
            "Must specify a single service ID to watch",
        ),
    ] {
        assert_eq!(parsed(params).err().as_deref(), Some(want));
    }
    let (watch, warnings) =
        parsed(json!({"type": "key", "key": "/a", "token": "s3cr3t"})).expect("one");
    assert!(
        watch.token == Secret::new("s3cr3t") && warnings.len() == 1,
        "{warnings:?}"
    );
}

/// What a handler of type `kind` got when its body was the `nth` one that the log has in full.
fn body_of(kind: &str, nth: usize) -> String {
    let log = recorded(LOG);
    let (mut all, mut is_it) = (Vec::new(), false);
    for row in log.lines() {
        if let Some(body) = row.strip_prefix("      whole body: '") {
            if is_it {
                let body = body.strip_suffix("\\n'").expect("a line feed");
                all.push(body.replace("\\'", "'") + "\n");
            }
        } else if row.contains(" runs, index ") {
            is_it = row.contains(&format!(" {kind} runs, "));
        }
    }
    all.remove(nth)
}

// req: WCH-001 (`events.md` §3.1)
#[test]
fn the_recorded_bodies() {
    // As the HTTP API has them (`http-api.md` §3.3 and §9.4).
    let meta = json!({"consul-network-segment": "", "consul-version": "2.1.1"});
    let node = |name: &str, id: &str, ip: &str, from: u64, to: u64| {
        json!({"ID": format!("00000000-0000-4000-8000-000000000{id}"), "Node": name, "Address": ip,
            "Datacenter": "dc1", "TaggedAddresses": {"lan": ip, "lan_ipv4": ip, "wan": ip, "wan_ipv4": ip},
            "Meta": meta, "CreateIndex": from, "ModifyIndex": to})
    };
    let c1 = node("c1", "903", "10.92.242.31", 20, 21);
    let s1 = node("s1", "901", "10.92.242.11", 14, 17);
    let check = |node: &str, id: &str, name: &str, status: &str, output: &str, index: u64| {
        let (service, tags, kind) = match id {
            "web" => ("web", json!(["v1"]), "ttl"),
            _ => ("", json!([]), ""),
        };
        json!({"Node": node, "CheckID": id, "Name": name, "Status": status, "Notes": "", "Output": output,
            "ServiceID": service, "ServiceName": service, "ServiceTags": tags, "Type": kind, "Interval": "",
            "Timeout": "", "ExposedPort": 0, "Definition": {}, "CreateIndex": index, "ModifyIndex": index})
    };
    let serf = |node, index| {
        check(
            node,
            "serfHealth",
            "Serf Health Status",
            "passing",
            "Agent alive and reachable",
            index,
        )
    };
    let web = json!([{"Node": c1, "Service": {"ID": "web", "Service": "web", "Tags": ["v1"], "Address": "",
        "Meta": null, "Port": 80, "Weights": {"Passing": 1, "Warning": 1}, "EnableTagOverride": false,
        "Proxy": {"Mode": "", "MeshGateway": {}, "Expose": {}}, "Connect": {}, "PeerName": "",
        "CreateIndex": 30, "ModifyIndex": 30},
        "Checks": [serf("c1", 20), check("c1", "web", "Service 'web' check", "critical", "", 30)]}]);
    let entry = json!([{"LockIndex": 0, "Key": "k/a", "Flags": 0, "Value": "MQ==", "CreateIndex": 23,
        "ModifyIndex": 23}]);
    let (key, prefix) = (
        json!({"type": "key", "key": "k/a"}),
        json!({"type": "keyprefix", "prefix": "k/"}),
    );
    let service = json!({"type": "service", "service": "web"});
    for (params, answer, kind, nth) in [
        (&key, Some(&entry), "key", 0),
        (&key, None, "key", 2),
        (&prefix, Some(&entry), "keyprefix", 0),
        (&prefix, None, "keyprefix", 2),
        (
            &json!({"type": "nodes"}),
            Some(&json!([c1, s1])),
            "nodes",
            0,
        ),
        (
            &json!({"type": "services"}),
            Some(&json!({"consul": []})),
            "services",
            0,
        ),
        (&service, Some(&json!([])), "service", 0),
        (&service, Some(&web), "service", 2),
        (
            &json!({"type": "checks"}),
            Some(&json!([serf("c1", 20), serf("s1", 14)])),
            "checks",
            0,
        ),
        (&json!({"type": "event"}), Some(&json!([])), "event", 0),
    ] {
        let answer = answer.map(ToString::to_string);
        let got = of(params.clone())
            .body(answer.as_deref().map(str::as_bytes))
            .expect(kind);
        assert_eq!(
            String::from_utf8_lossy(&got.0),
            body_of(kind, nth),
            "{kind} {nth}"
        );
    }
}

// req: WCH-001 (`events.md` §3.1)
#[test]
fn what_an_answer_holds_beside_that() {
    let body = |params, answer: &str| {
        let got = of(params).body(Some(answer.as_bytes()));
        got.map(|(body, _)| String::from_utf8_lossy(&body).into_owned())
    };
    // `http-api.md` §9.4: a definition has only what is set.
    let check = r#"[{"CheckID":"c","Definition":{"Interval":"10s","HTTP":"http://x?a&b","Header":{"a":["1"]},"TTL":5}}]"#;
    let got = body(json!({"type": "checks"}), check).expect("checks");
    let want = r#""Definition":{"Interval":"10s","Timeout":"0s","DeregisterCriticalServiceAfter":"0s","HTTP":"http://x?a\u0026b","Header":{"a":["1"]},"Method":"","#;
    assert!(got.contains(want) && !got.contains("TTL"), "{got}");
    // What is not zero is not lost: no recording says where it stands.
    let service = r#"[{"Node":{},"Service":{"ID":"a","Kind":"connect-proxy","PeerName":"","TaggedAddresses":{"lan":{"Port":1}},"Proxy":{"Mode":"","DestinationServiceName":"b"}},"Checks":null}]"#;
    let got = body(json!({"type": "service", "service": "a"}), service).expect("a service");
    for want in [
        r#""Proxy":{"MeshGateway":{},"Expose":{},"DestinationServiceName":"b"},"Connect":{},"Kind":"connect-proxy","TaggedAddresses":{"lan":{"Port":1}}},"#,
        r#""Checks":null}]"#,
    ] {
        assert!(got.contains(want), "{got}");
    }
    assert!(!got.contains("PeerName"), "{got}");
    let event = r#"[{"ID":"i","Name":"n","Payload":null,"NodeFilter":"","ServiceFilter":"","TagFilter":"","Version":1,"LTime":3}]"#;
    assert_eq!(
        body(json!({"type": "event"}), event),
        Ok(format!("{event}\n"))
    );
    let own = r#"{"ID":"a","ContentHash":"1d5d"}"#;
    let one = json!({"type": "agent_service", "service_id": "a"});
    assert_eq!(body(one, &format!("{own}\n")), Ok(format!("{own}\n")));
    // Nothing of what came stands in an error.
    let why = body(
        json!({"type": "key", "key": "k"}),
        r#"[{"Key":"k","Flags":"s3cr3t"}]"#,
    );
    let why = why.expect_err("no number");
    assert!(
        why.contains("not the JSON expected here") && !why.contains("s3cr3t"),
        "{why}"
    );
    let why = of(json!({"type": "nodes"})).body(None).map(|_| ());
    assert_eq!(why, Err("Unexpected response code: 404 ()".to_owned()));
}

/// An agent that answers by script, each after a time, and then never.
#[derive(Default)]
struct Script {
    answers: Mutex<VecDeque<(Duration, Result<Answer, String>)>>,
    /// When it was asked for what.
    asked: Mutex<Vec<(Instant, String)>>,
}

impl Asks for Script {
    fn get<'a>(&'a self, path: String, _: &'a Secret) -> Asked<'a> {
        self.asked
            .lock()
            .expect("no panic")
            .push((Instant::now(), path));
        let next = self.answers.lock().expect("no panic").pop_front();
        Box::pin(async move {
            match next {
                Some((after, answer)) => {
                    sleep(after).await;
                    answer
                }
                None => std::future::pending().await,
            }
        })
    }
}

#[expect(clippy::unnecessary_wraps, reason = "an answer stands beside errors")]
fn say(index: u64, body: &str) -> Result<Answer, String> {
    Ok(Answer {
        body: Some(Bytes::copy_from_slice(body.as_bytes())),
        index,
        hash: None,
    })
}

struct Followed {
    script: Arc<Script>,
    sender: Sender<Option<Seen>>,
    states: Receiver<Option<Seen>>,
    failed: Arc<Mutex<Vec<(String, u64)>>>,
}

impl Followed {
    fn new(params: Value, answers: Vec<(u64, Result<Answer, String>)>) -> Self {
        let script = Arc::<Script>::default();
        let answers = answers
            .into_iter()
            .map(|(s, a)| (Duration::from_secs(s), a));
        script.answers.lock().expect("no panic").extend(answers);
        let env = Env::new(
            Arc::new(SystemClock::new()),
            Arc::new(SystemRng::with_seed(7)),
            Arc::new(RandomIdGen),
        );
        let (tx, states) = channel(None);
        let failed = Arc::<Mutex<Vec<_>>>::default();
        let all = Arc::clone(&failed);
        let failed_with = move |why: &str, again: Duration| {
            all.lock()
                .expect("no panic")
                .push((why.to_owned(), again.as_secs()));
        };
        let asks: Arc<dyn Asks> = Arc::<Script>::clone(&script);
        tokio::spawn(follow(of(params), asks, env, tx.clone(), failed_with));
        Self {
            script,
            sender: tx,
            states,
            failed,
        }
    }

    /// Index and body of each state until nothing comes for an hour.
    async fn all(&mut self) -> Vec<(u64, String)> {
        let mut all = Vec::new();
        while let Ok(Ok(())) = timeout(Duration::from_secs(3600), self.states.changed()).await {
            let seen = self.states.borrow_and_update().clone().expect("a state");
            let body = String::from_utf8_lossy(&seen.body).trim_end().to_owned();
            all.push((seen.index, body));
        }
        all
    }

    fn paths(&self) -> Vec<String> {
        let asked = self.script.asked.lock().expect("no panic");
        asked.iter().map(|(_, path)| path.clone()).collect()
    }

    /// The time from each question to the next.
    fn gaps(&self) -> Vec<Duration> {
        let asked = self.script.asked.lock().expect("no panic");
        asked.windows(2).map(|w| w[1].0 - w[0].0).collect()
    }
}

fn event() -> Value {
    json!({"type": "event"})
}

fn named(name: &str) -> String {
    format!("[{{\"Name\":\"{name}\"}}]")
}

fn names(states: &[(u64, String)]) -> Vec<(u64, String)> {
    let name = |body: &str| {
        let body: Value = serde_json::from_str(body).expect("JSON");
        body[0]["Name"].as_str().unwrap_or_default().to_owned()
    };
    states.iter().map(|(i, b)| (*i, name(b))).collect()
}

// req: WCH-001 (`events.md` §3.2)
#[tokio::test(start_paused = true)]
async fn a_moved_index_is_no_change() {
    let answers = vec![
        (0, say(5, &named("a"))),
        (9, say(6, &named("a"))),
        (9, say(7, &named("b"))),
    ];
    let mut f = Followed::new(event(), answers);
    let all = f.all().await;
    assert_eq!(names(&all), [(5, "a".to_owned()), (7, "b".to_owned())]);
    let want = [
        "",
        "?index=5&wait=300s",
        "?index=6&wait=300s",
        "?index=7&wait=300s",
    ];
    assert_eq!(f.paths()[..4], want.map(|q| format!("/v1/event/list{q}")));
    // The one that is never answered.
    assert!(!f.failed.lock().expect("no panic").is_empty());
}

// req: WCH-001 (ruling M14-Q14)
#[tokio::test(start_paused = true)]
async fn tags_in_another_order_are_no_change() {
    let answers = vec![
        (0, say(5, r#"{"a":["y","x"]}"#)),
        (9, say(6, r#"{"a":["x","y"]}"#)),
        (9, say(7, r#"{"a":["x"]}"#)),
        (9, say(8, r#"{"a":[]}"#)),
    ];
    let got = Followed::new(json!({"type": "services"}), answers)
        .all()
        .await;
    let want = [
        (5, r#"{"a":["y","x"]}"#),
        (7, r#"{"a":["x"]}"#),
        (8, r#"{"a":[]}"#),
    ];
    assert_eq!(got, want.map(|(i, b)| (i, b.to_owned())));
}

// req: WCH-001 (`events.md` §3.2, ruling M14-Q14)
#[tokio::test(start_paused = true)]
async fn flags_are_one() {
    let entry = |flags: u64, to: u64| {
        say(
            to,
            &format!(
                r#"[{{"Key":"k","CreateIndex":1,"ModifyIndex":{to},"Flags":{flags},"Value":null}}]"#
            ),
        )
    };
    let gone = || Answer {
        body: None,
        index: 7,
        hash: None,
    };
    let answers = vec![
        (0, entry(0, 5)),
        (9, entry(5, 6)),
        (9, Ok(gone())),
        (9, Ok(gone())),
    ];
    let got = Followed::new(json!({"type": "key", "key": "k"}), answers)
        .all()
        .await;
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(got[1].1.contains("\"Flags\":5,\"Value\":null"), "{got:?}");
    assert_eq!(got[2], (7, "null".to_owned()));
}

// req: WCH-001 (`events.md` §3.2)
#[tokio::test(start_paused = true)]
async fn the_last_state_always_arrives() {
    let answers = (1..=100).map(|n| (0, say(n, &named(&n.to_string()))));
    let mut f = Followed::new(event(), answers.collect());
    f.states.changed().await.expect("a first one");
    assert_eq!(
        f.states.borrow_and_update().as_ref().map(|s| s.index),
        Some(1)
    );
    // Its handler takes long.
    sleep(Duration::from_secs(200)).await;
    assert_eq!(names(&f.all().await), [(100, "100".to_owned())]);
}

// req: WCH-001, EVT-001 (`events.md` §3.2, "event other" and "three at once" in `f1watch-*.txt`)
#[tokio::test(start_paused = true)]
async fn a_handler_gets_the_events_since_its_last_run() {
    let list = |ids: &[u32]| {
        let all = ids.iter().map(|id| json!({"ID": id.to_string()}));
        Value::from_iter(all).to_string()
    };
    let answers = vec![
        (0, say(1, &list(&[1, 2]))),
        (9, say(3, &list(&[1, 2, 3]))),
        // Two changes while a handler runs.
        (9, say(4, &list(&[1, 2, 3, 4]))),
        (1, say(5, &list(&[1, 2, 3, 4, 5]))),
        (9, Err("no server".to_owned())),
        // Nothing new, as no run.
        (0, say(5, &list(&[2, 3, 4, 5]))),
        // The last one is not there any more, as after a start of the agent.
        (9, say(7, &list(&[6, 7]))),
    ];
    let mut f = Followed::new(event(), answers);
    let mut all = Vec::new();
    while let Ok(Ok(())) = timeout(Duration::from_secs(3600), f.states.changed()).await {
        // Its handler takes 5 s after the first two.
        if all.len() == 2 {
            sleep(Duration::from_secs(5)).await;
        }
        let Some(seen) = take_state(&f.sender) else {
            continue;
        };
        let events: Vec<Value> = serde_json::from_slice(&seen.body).expect("JSON");
        let ids: Vec<_> = events.iter().filter_map(|e| e["ID"].as_str()).collect();
        all.push((seen.index, ids.concat()));
    }
    let want = [(1, "12"), (3, "3"), (5, "45"), (7, "67")];
    assert_eq!(all, want.map(|(i, ids)| (i, ids.to_owned())));
}

// req: WCH-001, EVT-001 (`events.md` §3.2): a sender may choose an ID that was used before.
#[tokio::test(start_paused = true)]
async fn an_id_that_was_used_before_hides_no_event() {
    let list = |all: &[(&str, u32)]| {
        let all = all
            .iter()
            .map(|(id, time)| json!({"ID": id, "LTime": time}));
        Value::from_iter(all).to_string()
    };
    let answers = vec![
        (0, say(1, &list(&[("a", 1)]))),
        (9, say(2, &list(&[("a", 1), ("b", 1), ("a", 2)]))),
        (
            9,
            say(
                3,
                &list(&[("a", 1), ("b", 1), ("a", 2), ("c", 1), ("a", 2), ("d", 1)]),
            ),
        ),
    ];
    let mut f = Followed::new(event(), answers);
    let mut all = Vec::new();
    while let Ok(Ok(())) = timeout(Duration::from_secs(3600), f.states.changed()).await {
        let Some(seen) = take_state(&f.sender) else {
            continue;
        };
        let events: Vec<Value> = serde_json::from_slice(&seen.body).expect("JSON");
        let ids = events
            .iter()
            .map(|e| format!("{}{}", e["ID"].as_str().unwrap_or_default(), e["LTime"]));
        all.push(ids.collect::<String>());
    }
    assert_eq!(all, ["a1", "b1a2", "c1a2d1"]);
}

// req: WCH-001: a restore (`http-api.md` §3.4)
#[tokio::test(start_paused = true)]
async fn a_lower_index_begins_anew() {
    let answers = vec![
        (0, say(307, &named("a"))),
        (9, say(291, &named("b"))),
        (9, say(292, &named("c"))),
    ];
    let mut f = Followed::new(event(), answers);
    let all = f.all().await;
    assert_eq!(all.iter().map(|s| s.0).collect::<Vec<_>>(), [307, 291, 292]);
    assert_eq!(f.paths()[2], "/v1/event/list?index=291&wait=300s");
}

// req: WCH-001
#[tokio::test(start_paused = true)]
async fn an_index_of_zero_does_not_spin() {
    let mut f = Followed::new(event(), (0..50).map(|_| (0, say(0, "[]"))).collect());
    assert_eq!(f.all().await.len(), 1);
    // With 0 no server would wait.
    assert_eq!(f.paths()[1], "/v1/event/list?index=1&wait=300s");
    let gaps = f.gaps();
    assert!(
        gaps[..50].iter().all(|gap| *gap >= Duration::from_secs(1)),
        "{gaps:?}"
    );
}

// req: WCH-001
#[tokio::test(start_paused = true)]
async fn constant_change_is_one_question_a_second() {
    let answers = (1..=50).map(|n| (0, say(n, &named(&n.to_string()))));
    let mut f = Followed::new(event(), answers.collect());
    assert_eq!(f.all().await.len(), 50);
    let gaps = f.gaps();
    let second = Duration::from_secs(1)..Duration::from_millis(1100);
    assert!(
        gaps[..50].iter().all(|gap| second.contains(gap)),
        "{gaps:?}"
    );
    // Who has waited for the answer does not wait again.
    let mut f = Followed::new(
        event(),
        vec![(0, say(1, "[]")), (9, say(2, "[]")), (9, say(3, "[]"))],
    );
    f.all().await;
    assert!(f.gaps()[1] < Duration::from_millis(9100), "{:?}", f.gaps());
}

// req: WCH-001 (ruling M14-Q5, `events.md` §3.4)
#[tokio::test(start_paused = true)]
async fn the_waits_of_q5() {
    let down = || (0, Err("No known Consul servers".to_owned()));
    let answers = vec![
        down(),
        (0, say(5, &named("a"))),
        down(),
        down(),
        down(),
        down(),
        (0, say(5, &named("a"))),
        down(),
    ];
    let mut f = Followed::new(event(), answers);
    // An outage changes nothing.
    assert_eq!(names(&f.all().await), [(5, "a".to_owned())]);
    let failed = f.failed.lock().expect("no panic")[..6].to_vec();
    let why = failed
        .iter()
        .all(|(why, _)| why == "No known Consul servers");
    let waits: Vec<_> = failed.iter().map(|(_, wait)| *wait).collect();
    assert!(why && waits == [5, 5, 20, 20, 20, 5], "{failed:?}");
    let gaps = f.gaps();
    let gaps: Vec<_> = [0, 2, 3, 4, 5, 7]
        .iter()
        .map(|at| gaps[*at].as_secs_f64())
        .collect();
    for (gap, wait) in gaps.iter().zip([5.0, 5.0, 20.0, 20.0, 20.0, 5.0]) {
        assert!((wait..=wait * 1.25 + 0.01).contains(gap), "{gaps:?}");
    }
    assert!(
        gaps[2].to_bits() != gaps[3].to_bits() && gaps[3].to_bits() != gaps[4].to_bits(),
        "not by chance: {gaps:?}"
    );
    // The index of before may be one of another history.
    assert_eq!(f.paths()[3], "/v1/event/list");
}

// req: WCH-001
#[tokio::test(start_paused = true)]
async fn an_answer_that_never_ends_is_an_error() {
    let mut f = Followed::new(
        event(),
        vec![
            (100_000, say(1, "[]")),
            (0, say(2, "[]")),
            (315, say(3, "[]")),
        ],
    );
    assert_eq!(f.all().await, [(2, "[]".to_owned())]);
    // The third one came within what a server may add to the wait.
    let asked = f.paths();
    assert_eq!(
        asked[..4],
        ["", "", "?index=2&wait=300s", "?index=3&wait=300s"].map(|q| format!("/v1/event/list{q}"))
    );
    assert!(f.gaps()[0] >= Duration::from_secs(65), "{:?}", f.gaps());
    assert_eq!(
        f.failed.lock().expect("no panic")[0],
        ("no answer in time".to_owned(), 5)
    );
}
