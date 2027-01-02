//! What each call asks for, and that it reads the answers recorded from Consul
//! (`fixtures/api/recorded/`).

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "tests"
)]

mod support;

use std::io::Write as _;
use std::path::Path;
use std::time::Duration;

use serde_json::{Value, json};
use support::{Act, Server, answer, ok};
use unsu_api::{
    AutopilotConfig, Client, Error, KvDelete, KvPut, NewSession, Query, RaftPeer, Settings,
};

fn client(server: &Server) -> Client {
    Client::new(Settings {
        address: server.addr.to_string(),
        ..Settings::default()
    })
    .expect("a client")
}

/// The recorded body of a step. What was masked there becomes a number, or what `mask` says for a
/// field.
fn recorded(scenario: &str, step: &str, mask: &[(&str, Value)]) -> String {
    fn unmask(value: &mut Value, name: &str, mask: &[(&str, Value)]) {
        match value {
            Value::Object(all) => all.iter_mut().for_each(|(k, v)| unmask(v, k, mask)),
            Value::Array(all) => all.iter_mut().for_each(|v| unmask(v, name, mask)),
            Value::String(text) if text == "<volatile>" || text.starts_with("<index:") => {
                let found = mask.iter().find(|(n, _)| *n == name);
                *value = found.map_or(json!(9), |(_, v)| v.clone());
            }
            _ => {}
        }
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/api/recorded");
    let text = std::fs::read(root.join(format!("{scenario}.json"))).expect("a recording");
    let all: Value = serde_json::from_slice(&text).expect("JSON");
    let steps = all["steps"].as_array().expect("steps");
    let found = steps.iter().find(|s| s["name"] == step);
    let mut body = found.expect("the step")["response"]["body"].clone();
    unmask(&mut body, "", mask);
    body.to_string()
}

fn dc1() -> Query {
    Query {
        dc: Some("dc1".to_owned()),
        ..Query::default()
    }
}

// req: CLI-001 (`http-api.md` §3.2, §7.7; cli.md §3.3, §6.5.3)
#[tokio::test]
async fn parameters_of_a_read() {
    let server = Server::answering(ok("[]"));
    let c = client(&server);
    let seconds = Duration::from_secs;
    for (query, want) in [
        (Query::default(), ""),
        (
            Query {
                dc: Some(String::new()),
                ..Query::default()
            },
            "",
        ),
        (
            Query {
                stale: true,
                ..dc1()
            },
            "?dc=dc1&stale=",
        ),
        (
            Query {
                consistent: true,
                wait: Some((0, seconds(15))),
                ..Query::default()
            },
            "?consistent=&wait=15000ms",
        ),
        (
            Query {
                near: Some("_agent".to_owned()),
                node_meta: vec![
                    ("rack".to_owned(), "r1".to_owned()),
                    ("a".to_owned(), "&b".to_owned()),
                ],
                filter: Some("Node == \"a+b\"".to_owned()),
                wait: Some((9, seconds(1))),
                ..Query::default()
            },
            "?filter=Node+%3D%3D+%22a%2Bb%22&index=9&near=_agent\
             &node-meta=rack%3Ar1&node-meta=a%3A%26b&wait=1000ms",
        ),
    ] {
        c.catalog_nodes(&query).await.expect(want);
        let line = server.lines().pop().expect("a request");
        assert_eq!(line, format!("GET /v1/catalog/nodes{want}"));
    }
}

// req: CLI-001 (`http-api.md` §4.5; cli.md §6.4)
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "two tables")]
async fn kv() {
    let entry = r#"[{"LockIndex":1,"Key":"k","Flags":18446744073709551615,"Value":"AP/+",
        "Session":"s","CreateIndex":5,"ModifyIndex":6},
        {"LockIndex":0,"Key":"k2","Flags":0,"Value":null,"CreateIndex":7,"ModifyIndex":7}]"#;
    let server = Server::start(move |seen, _| {
        Act::Keep(match seen.line.as_str() {
            line if line.contains("none") => answer(404, "X-Consul-Index: 7\r\n", b""),
            line if line.contains("noindex") => answer(200, "", b"[]"),
            line if line.contains("keys=") => ok("[\"d/a/\",\"d/b\"]"),
            line if line.starts_with("GET") => ok(entry),
            line if line.contains("cas=1") => ok("false\n"),
            _ => ok("true"),
        })
    });
    let c = client(&server);
    let any = Query::default();
    let last = || server.seen().pop().expect("a request");

    let (index, one) = c.kv_get("/k", &any).await.expect("read").expect("there");
    assert_eq!(last().line, "GET /v1/kv/k");
    assert_eq!((index, one.key.as_str()), (7, "k"));
    assert_eq!(one.value.expect("a value").0, [0, 0xff, 0xfe]);
    assert_eq!((one.flags, one.session.as_str()), (u64::MAX, "s"));

    let (index, all) = c.kv_list("k", &dc1()).await.expect("read").expect("there");
    assert_eq!(last().line, "GET /v1/kv/k?dc=dc1&recurse=");
    assert_eq!((index, all.len()), (7, 2));
    assert_eq!((all[1].value.clone(), all[1].modify_index), (None, 7));

    let (_, keys) = c
        .kv_keys("d/", "/", &any)
        .await
        .expect("read")
        .expect("some");
    assert_eq!(last().line, "GET /v1/kv/d/?keys=&separator=%2F");
    assert_eq!(keys, ["d/a/", "d/b"]);
    c.kv_keys("", "", &any).await.expect("read");
    assert_eq!(last().line, "GET /v1/kv/?keys=");

    assert!(c.kv_get("none", &any).await.expect("read").is_none());
    assert!(c.kv_list("none", &any).await.expect("read").is_none());
    assert!(c.kv_get("noindex", &any).await.expect("read").is_none());
    let (index, all) = c.kv_list("noindex", &any).await.expect("read").expect("[]");
    assert_eq!((index, all.len()), (0, 0));
    // Somebody who waits would ask without a pause.
    let query = Query {
        wait: Some((3, Duration::from_secs(1))),
        ..Query::default()
    };
    let e = c.kv_list("noindex", &query).await.expect_err("no index");
    assert!(e.to_string().ends_with(": no X-Consul-Index"), "{e}");

    let session = || Some("a&b".to_owned());
    for (how, want, line) in [
        (KvPut::default(), true, "PUT /v1/kv/k"),
        (
            KvPut {
                flags: 3,
                cas: Some(0),
                ..KvPut::default()
            },
            true,
            "PUT /v1/kv/k?cas=0&flags=3",
        ),
        (
            KvPut {
                cas: Some(1),
                dc: Some("dc1".to_owned()),
                ..KvPut::default()
            },
            false,
            "PUT /v1/kv/k?cas=1&dc=dc1",
        ),
        (
            KvPut {
                flags: u64::MAX,
                acquire: session(),
                ..KvPut::default()
            },
            true,
            "PUT /v1/kv/k?acquire=a%26b&flags=18446744073709551615",
        ),
        (
            KvPut {
                release: session(),
                ..KvPut::default()
            },
            true,
            "PUT /v1/kv/k?release=a%26b",
        ),
    ] {
        let value = vec![0, 0xff, b'\n'];
        assert_eq!(c.kv_put("k", value.clone(), how).await.expect(line), want);
        assert_eq!(last().line, line);
        assert_eq!(last().body, value);
    }
    c.kv_put("empty", vec![], KvPut::default())
        .await
        .expect("written");
    assert_eq!(last().header("content-length"), Some("0"));

    for (key, how, want, line) in [
        ("k", KvDelete::default(), true, "DELETE /v1/kv/k"),
        (
            "/",
            KvDelete {
                recurse: true,
                dc: Some("dc1".to_owned()),
                ..KvDelete::default()
            },
            true,
            "DELETE /v1/kv/?dc=dc1&recurse=",
        ),
        (
            "k",
            KvDelete {
                cas: Some(1),
                ..KvDelete::default()
            },
            false,
            "DELETE /v1/kv/k?cas=1",
        ),
    ] {
        assert_eq!(c.kv_delete(key, how).await.expect(line), want);
        assert_eq!(last().line, line);
    }
}

// req: CLI-001 (`http-api.md` §4.3)
#[tokio::test]
async fn catalog() {
    let server = Server::start(|seen, _| {
        let path = seen.line.strip_prefix("GET /v1/catalog/").expect("a read");
        Act::Keep(ok(&match path {
            "datacenters" => recorded("catalog", "datacenters", &[]),
            "nodes" => recorded("catalog", "nodes", &[]),
            "services" => recorded("catalog", "services", &[]),
            "service/web" => recorded("catalog", "service-web", &[]),
            "node/ext-1" => recorded("catalog", "node-ext1", &[]),
            _ => "null".to_owned(),
        }))
    });
    let c = client(&server);
    let any = Query::default();
    assert_eq!(
        c.catalog_datacenters(&any).await.expect("read"),
        ["unsu-ref"]
    );
    let nodes = c.catalog_nodes(&any).await.expect("read");
    assert_eq!(nodes.len(), 2);
    assert_eq!(
        (nodes[0].node.as_str(), nodes[0].address.as_str()),
        ("ext-1", "192.0.2.51")
    );
    let services = c.catalog_services(&any).await.expect("read").expect("some");
    assert_eq!(services["web"], ["v1", "primary", "v2"]);
    let web = c.catalog_service("web", &any).await.expect("read");
    assert!(web.iter().all(|s| s.service_name == "web") && !web.is_empty());
    let node = c
        .catalog_node("ext-1", &any)
        .await
        .expect("read")
        .expect("there");
    let services = node.services.expect("some");
    assert_eq!(services["web1"].as_ref().map(|s| s.port), Some(8080));

    // Nothing there.
    assert!(c.catalog_node("a/b c", &any).await.expect("read").is_none());
    assert_eq!(
        server.lines().pop().as_deref(),
        Some("GET /v1/catalog/node/a%2Fb%20c")
    );
    assert_eq!(c.catalog_service("x", &any).await.expect("read").len(), 0);
    let count = server.seen().len();
    for name in ["", ".", ".."] {
        let got = c.catalog_node(name, &any).await;
        assert!(matches!(got, Err(Error::Settings(_))), "{got:?}");
    }
    assert_eq!(server.seen().len(), count);
}

// req: CLI-001 (`http-api.md` §4.2, §7.6, §9.26)
#[tokio::test]
async fn agent() {
    let server = Server::start(|seen, _| {
        Act::Keep(ok(&match seen.line.split_once('?') {
            _ if seen.line.contains("/self") => {
                let mask = [
                    "cpu_count",
                    "goroutines",
                    "max_procs",
                    "event_queue",
                    "event_time",
                    "health_score",
                    "intent_queue",
                    "member_time",
                    "query_queue",
                    "query_time",
                ];
                recorded("agent-self", "self", &mask.map(|name| (name, json!("9"))))
            }
            Some((_, query)) if query.starts_with("wan") => "null".to_owned(),
            _ if seen.line.contains("members") => recorded("agent-self", "members-server", &[]),
            _ => String::new(),
        }))
    });
    let c = client(&server);
    let me = c.agent_self().await.expect("read");
    assert_eq!(me.config.datacenter, "unsu-ref");
    assert_eq!(me.config.version, "2.1.1");
    assert_eq!(me.stats["consul"]["known_servers"], "3");

    let filter = Some("Name == \"server-1\"");
    let members = c.agent_members(false, Some("_all"), filter);
    let members = members.await.expect("read");
    assert_eq!(members.len(), 1);
    assert_eq!(
        (members[0].name.as_str(), members[0].status),
        ("server-1", 1)
    );
    let wan = c.agent_members(true, None, None).await;
    assert_eq!(wan.expect("read").len(), 0);

    // cli.md §6.3; the answers have no body
    let service = json!({"Name": "x", "Check": null, "Checks": null});
    c.service_register(&service, None).await.expect("written");
    let seen = server.seen().pop().expect("a request");
    assert_eq!(seen.header("content-type"), Some("application/json"));
    assert_eq!(
        serde_json::from_slice::<Value>(&seen.body).expect("JSON"),
        service
    );
    c.service_deregister("a/b", Some("dc1"))
        .await
        .expect("written");
    assert_eq!(
        server.lines(),
        [
            "GET /v1/agent/self",
            "GET /v1/agent/members?filter=Name+%3D%3D+%22server-1%22&segment=_all",
            "GET /v1/agent/members?wan=1",
            "PUT /v1/agent/service/register",
            "PUT /v1/agent/service/deregister/a%2Fb?dc=dc1",
        ]
    );
    // A body that cannot be JSON is not sent.
    let bad = std::collections::BTreeMap::from([((1, 2), 3)]);
    let got = c.service_register(&bad, None).await;
    assert!(matches!(got, Err(Error::Settings(_))), "{got:?}");
    assert_eq!(server.seen().len(), 5);
}

// req: CLI-001, LOCK-001 (`http-api.md` §4.6; cli.md §6.5.1 to §6.5.3)
#[tokio::test]
async fn session() {
    let server = Server::start(|seen, _| {
        Act::Keep(match seen.line.as_str() {
            line if line.contains("create") => ok("{\"ID\":\"s1\"}"),
            line if line.contains("renew/gone") => answer(404, "", b"Session id 'gone' not found"),
            line if line.contains("renew/proxy") => answer(404, "", b"no route"),
            line if line.contains("destroy") => ok("true"),
            line if line.contains("info/gone") => ok("[]"),
            _ => ok(&recorded("session", "renew-no-ttl", &[])),
        })
    });
    let c = client(&server);
    for (behavior, want) in [
        (None, r#"{"Name":"n","TTL":"15s"}"#),
        (
            Some("delete".to_owned()),
            r#"{"Behavior":"delete","Name":"n","TTL":"15s"}"#,
        ),
    ] {
        let new = NewSession {
            behavior,
            name: "n".to_owned(),
            ttl: "15s".to_owned(),
            ..NewSession::default()
        };
        let id = c.session_create(&new, Some("dc1")).await.expect("created");
        assert_eq!(id, "s1");
        let seen = server.seen().pop().expect("a request");
        assert_eq!(seen.line, "PUT /v1/session/create?dc=dc1");
        assert_eq!(String::from_utf8(seen.body).expect("UTF-8"), want);
    }
    let renewed = c.session_renew("s1", None).await.expect("read");
    let renewed = renewed.expect("there");
    let sent = server.seen().pop().expect("a request");
    assert_eq!(sent.header("content-length"), Some("0"));
    assert_eq!(renewed.behavior, "release");
    assert_eq!(renewed.lock_delay, 15_000_000_000);
    assert!(c.session_renew("gone", None).await.expect("read").is_none());
    // Not every 404 says that the session is gone.
    let e = c.session_renew("proxy", None).await.expect_err("404");
    assert!(matches!(e, Error::Status { code: 404, .. }), "{e:?}");
    c.session_destroy("s1", None).await.expect("destroyed");
    assert_eq!(
        server.lines()[2..],
        [
            "PUT /v1/session/renew/s1",
            "PUT /v1/session/renew/gone",
            "PUT /v1/session/renew/proxy",
            "PUT /v1/session/destroy/s1",
        ]
    );
}

// req: CLI-001 (`http-api.md` §7.4; cli.md §6.6)
#[tokio::test]
async fn autopilot() {
    let config = r#"{"CleanupDeadServers":true,"LastContactThreshold":"200ms",
        "MaxTrailingLogs":250,"MinQuorum":0,"ServerStabilizationTime":"1h0m0s",
        "RedundancyZoneTag":"z","DisableUpgradeMigration":false,"UpgradeVersionTag":"",
        "CreateIndex":4,"ModifyIndex":6,"NewField":{"a":1}}"#;
    let server = Server::start(move |seen, _| {
        let mask = [
            ("LastContact", json!("1.5ms")),
            ("StableSince", json!("2026-12-20T09:10:11.5Z")),
            ("Status", json!("voter")),
            ("Meta", json!({"consul-version": "2.1.1"})),
            ("Voters", json!(["a", "b"])),
            ("Leader", json!("a")),
        ];
        Act::Keep(match seen.line.as_str() {
            line if line.contains("/state") => ok(&recorded("operator-autopilot", "state", &mask)),
            line if line.contains("dc=bad") => ok(&config.replace("200ms", "value-to-hide")),
            line if line.starts_with("GET") => ok(config),
            line if line.contains("cas=6") => ok("true"),
            _ => ok("false"),
        })
    });
    let c = client(&server);
    let read = c.autopilot_configuration(&dc1()).await.expect("read");
    assert_eq!(read.last_contact_threshold, 200_000_000);
    assert_eq!(read.server_stabilization_time, 3_600_000_000_000);
    assert_eq!((read.max_trailing_logs, read.modify_index), (250, 6));

    // One field changes, the others stay, the unknown one too.
    let config: Value = serde_json::from_str(config).expect("JSON");
    let changed = AutopilotConfig {
        last_contact_threshold: 1_500_000_000,
        ..read
    };
    let set = |cas| c.autopilot_set_configuration(&changed, cas, Some("dc1"));
    assert!(set(Some(6)).await.expect("written"));
    let body = server.seen().pop().expect("a request");
    let mut want = config;
    want["LastContactThreshold"] = json!("1.5s");
    assert_eq!(
        serde_json::from_slice::<Value>(&body.body).expect("JSON"),
        want
    );
    assert!(!set(Some(5)).await.expect("refused"));
    assert!(!set(None).await.expect("refused"));

    let state = c.autopilot_state(&Query::default()).await.expect("read");
    assert_eq!((state.failure_tolerance, state.servers.len()), (1, 3));
    let first = state.servers.values().next().expect("a server");
    assert_eq!(
        (first.name.as_str(), first.last_contact.as_str()),
        ("server-1", "1.5ms")
    );
    // `state -format=json` prints the fields in this order (cli.md §6.6).
    let text = serde_json::to_string(&state).expect("JSON");
    let names = "Healthy FailureTolerance OptimisticFailureTolerance Servers ID Name Address \
                 NodeStatus Version LastContact LastTerm LastIndex Healthy StableSince \
                 ReadReplica Status Meta NodeType";
    let mut rest = text.as_str();
    for name in names.split_whitespace() {
        let at = rest.find(&format!("\"{name}\":")).expect(name);
        rest = &rest[at + 1..];
    }
    assert!(
        text.ends_with(r#""Leader":"a","Voters":["a","b"]}"#),
        "{text}"
    );
    assert_eq!(
        server.lines(),
        [
            "GET /v1/operator/autopilot/configuration?dc=dc1",
            "PUT /v1/operator/autopilot/configuration?cas=6&dc=dc1",
            "PUT /v1/operator/autopilot/configuration?cas=5&dc=dc1",
            "PUT /v1/operator/autopilot/configuration?dc=dc1",
            "GET /v1/operator/autopilot/state",
        ]
    );
    let bad = Query {
        dc: Some("bad".to_owned()),
        ..Query::default()
    };
    let e = c
        .autopilot_configuration(&bad)
        .await
        .expect_err("no duration");
    assert!(!e.to_string().contains("hide"), "{e}");
}

// req: CLI-001 (`http-api.md` §7.3; cli.md §6.7)
#[tokio::test]
async fn raft() {
    let server = Server::start(|seen, _| {
        Act::Keep(match seen.line.split(' ').next() {
            Some("GET") => ok(
                r#"{"Servers":[{"ID":"a","Node":"s1","Address":"10.0.0.1:8300","Leader":true,
                    "ProtocolVersion":"3","Voter":true,"LastIndex":12}],"Index":0}"#,
            ),
            Some("POST") => ok("{\"Success\":true}"),
            _ => ok(""),
        })
    });
    let c = client(&server);
    let stale = Query {
        stale: true,
        ..Query::default()
    };
    let read = c.raft_configuration(&stale).await;
    let servers = read.expect("read").servers.expect("some");
    assert_eq!((servers[0].id.as_str(), servers[0].last_index), ("a", 12));
    let removed = c.raft_remove_peer(RaftPeer::Id("a"), None).await;
    removed.expect("removed");
    let removed = c.raft_remove_peer(RaftPeer::Address("1.2.3.4:8300"), Some("dc1"));
    removed.await.expect("removed");
    assert!(c.raft_transfer_leader(None, None).await.expect("done"));
    assert!(c.raft_transfer_leader(Some("b"), None).await.expect("done"));
    assert_eq!(
        server.lines(),
        [
            "GET /v1/operator/raft/configuration?stale=",
            "DELETE /v1/operator/raft/peer?id=a",
            "DELETE /v1/operator/raft/peer?address=1.2.3.4%3A8300&dc=dc1",
            "POST /v1/operator/raft/transfer-leader",
            "POST /v1/operator/raft/transfer-leader?id=b",
        ]
    );
    let seen = server.seen();
    let lengths: Vec<_> = seen.iter().map(|s| s.header("content-length")).collect();
    assert_eq!(lengths, [None, None, None, Some("0"), Some("0")]);
}

// req: SNAP-001, SNAP-002 (`http-api.md` §7.5; cli.md §6.8)
#[tokio::test]
async fn a_cut_snapshot_is_an_error() {
    let head = "HTTP/1.1 200 OK\r\nX-Consul-Index: 42\r\nTransfer-Encoding: chunked\r\n\r\n";
    let server = Server::start(move |_, n| {
        let whole = format!("{head}3\r\n\u{1f}\u{8}a\r\n3\r\nbcd\r\n0\r\n\r\n");
        Act::Close(match n {
            0 => whole.into(),
            // without its end; in a chunk; with a length
            1 => whole.trim_end_matches("0\r\n\r\n").into(),
            2 => format!("{head}9\r\nabc").into(),
            3 => "HTTP/1.1 200 OK\r\nX-Consul-Index: 42\r\nContent-Length: 9\r\n\r\nabc".into(),
            4 => answer(200, "", b"abc"),
            5 => answer(500, "", b"No cluster leader"),
            _ => ok("abc"),
        })
    });
    let c = client(&server);
    let any = Query::default();
    let mut to = Vec::new();
    let query = Query {
        stale: true,
        ..dc1()
    };
    assert_eq!(c.snapshot_save(&query, &mut to).await.expect("whole"), 42);
    assert_eq!(to, b"\x1f\x08abcd");
    assert_eq!(server.lines(), ["GET /v1/snapshot?dc=dc1&stale="]);
    for _ in 0..3 {
        let e = c
            .snapshot_save(&any, &mut Vec::new())
            .await
            .expect_err("cut");
        assert!(matches!(e, Error::File(_)), "{e:?}");
        assert!(e.to_string().ends_with(": unexpected EOF"), "{e}");
    }
    let e = c.snapshot_save(&any, &mut Vec::new()).await;
    let e = e.expect_err("no index");
    let want = format!("http://{}/v1/snapshot\": no X-Consul-Index", server.addr);
    assert!(e.to_string().contains(&want), "{e}");
    let e = c
        .snapshot_save(&any, &mut Vec::new())
        .await
        .expect_err("500");
    assert_eq!(
        e.to_string(),
        "Unexpected response code: 500 (No cluster leader)"
    );
    // The disk is full.
    let full = std::fs::File::options().write(true).open("/dev/full");
    let full = tokio::fs::File::from_std(full.expect("/dev/full"));
    let e = c.snapshot_save(&any, full).await;
    let e = e.expect_err("full");
    assert!(matches!(e, Error::File(_)), "{e:?}");
    assert_eq!(e.to_string(), "no space left on device");
}

// req: SNAP-002 (`http-api.md` §7.5; ruling M7-Q26)
#[tokio::test]
async fn a_restore_sends_the_file() {
    let server = Server::start(|_, n| match n {
        0 | 1 => Act::Keep(ok("")),
        2 => Act::Close(answer(500, "", b"failed to decompress snapshot: EOF")),
        _ => Act::Close(Vec::new()),
    });
    let c = client(&server);
    let content: Vec<u8> = (0..300_000_u32).flat_map(u32::to_le_bytes).collect();
    let mut file = tempfile::tempfile().expect("a file");
    // It is read from the start, whoever read it before.
    file.write_all(&content).expect("written");
    let len = content.len() as u64;
    let again = || file.try_clone().expect("a copy");
    let query = Query {
        stale: true,
        ..dc1()
    };
    c.snapshot_restore(again(), len, &query)
        .await
        .expect("restored");
    let seen = server.seen().pop().expect("a request");
    assert_eq!(seen.line, "PUT /v1/snapshot?dc=dc1");
    assert_eq!(seen.header("content-length"), Some("1200000"));
    assert_eq!(seen.header("transfer-encoding"), None);
    // Not `assert_eq!`: it would print a megabyte.
    assert!(seen.body.iter().eq(&content));
    // No byte beyond the length.
    c.snapshot_restore(again(), 5, &query)
        .await
        .expect("restored");
    assert_eq!(server.seen()[1].body, content[..5]);

    let e = c
        .snapshot_restore(again(), len, &query)
        .await
        .expect_err("500");
    assert!(matches!(e, Error::Status { code: 500, .. }), "{e:?}");
    let e = c
        .snapshot_restore(again(), len, &query)
        .await
        .expect_err("lost");
    assert!(matches!(e, Error::Lost(_)), "{e:?}");
    // The file is shorter than it was, or cannot be read: the server never sees a whole request.
    let count = server.seen().len();
    let dir = std::fs::File::open(std::env::temp_dir()).expect("a directory");
    for (file, len, want) in [
        (again(), len + 1, "the file is shorter than it was"),
        (dir, 5, "is a directory"),
    ] {
        let e = c.snapshot_restore(file, len, &query).await;
        let e = e.expect_err(want);
        assert!(matches!(e, Error::File(_)), "{e:?}");
        assert_eq!(e.to_string(), want);
    }
    assert_eq!(server.seen().len(), count);
}

// req: CLI-002: Go writes an empty list or map as `null`.
#[tokio::test]
async fn null_is_empty() {
    let any = Query::default();
    let server = Server::answering(ok("{\"Servers\":null,\"Voters\":null}"));
    let state = client(&server).autopilot_state(&any).await.expect("read");
    assert!(state.servers.is_empty() && state.voters.is_none());
    let server = Server::answering(ok("{\"Config\":null,\"Stats\":null}"));
    let agent = client(&server).agent_self().await.expect("read");
    assert!(agent.stats.is_empty() && agent.config.version.is_empty());
}
