//! `/v1/agent/self`, `members` and `host` (http-api.md §7.6, §9.13, §9.26; rulings M5-Q81 to Q85).
#![allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::panic)] // test-only crate

mod common;

use std::collections::BTreeSet;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::response::Response;
use common::support::{self, Cluster, NodeOpts, SERF_WAN, wait_until};
use common::{Host, assert_answer, get, on_host, recorded, request, same, send};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use tokio::time::timeout;
use tower::ServiceExt as _;
use unsu_http::{Api, router};

const SELF: &str = "/v1/agent/self";
const MEMBERS: &str = "/v1/agent/members";
const HOST: &str = "/v1/agent/host";

const HCL: &str = "datacenter = \"unsu-ref\"\n";

/// The API of server `i`, with its name.
fn host(c: &Cluster, i: usize) -> Host {
    Host::new(c, i, &format!("{HCL}node_name = \"s{i}\"\n"))
}

/// Runs `test` with three servers in one LAN pool, and the number of the leader.
fn on_nodes<T: Future<Output = ()> + 'static>(test: impl FnOnce(Cluster, usize) -> T + 'static) {
    let mut sim = support::sim(180);
    let opts = NodeOpts {
        n: 3,
        expect: 3,
        hcl: HCL.into(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    let driver = c.clone();
    sim.client("test", async move {
        c.started().await?;
        let leader = c.wait_leader(&c.all()).await?;
        wait_until("every pool to have all", || {
            c.all().iter().all(|i| support::alive(&c, *i) == 3)
        })
        .await?;
        // A server sets this tag only once the group has an ID.
        wait_until("every pool to have the group of all", || {
            let group = c.server(leader).and_then(|s| s.group());
            let group = group.map(|id| unsu_rpc::group_hex(&id));
            group.is_some()
                && c.all().iter().all(|i| {
                    let members = c.node(*i).unwrap().membership().lan().members();
                    let mut tags = members.iter().map(|m| m.tags.get("unsu_group"));
                    tags.all(|tag| tag == group.as_ref())
                })
        })
        .await?;
        test(c, leader).await;
        Ok(())
    });
    driver.run(&mut sim);
}

/// The body of a 200.
async fn body(app: &Router, path: &str) -> Value {
    let a = get(app, path).await;
    assert_eq!(a.status, 200, "{path}");
    assert_eq!(a.header("content-type"), Some("application/json"), "{path}");
    a.json()
}

async fn refusal(app: &Router, path: &str) -> (u16, String) {
    let a = get(app, path).await;
    (a.status.as_u16(), a.text().to_owned())
}

fn names(members: &Value) -> Vec<&str> {
    let members = members.as_array().unwrap().iter();
    members.map(|m| m["Name"].as_str().unwrap()).collect()
}

/// `got` has the names of the recorded `want` at every depth, and besides them `more`.
fn assert_names(want: &Value, got: &Value, at: &str, more: &mut Vec<String>) {
    let Value::Object(want) = want else { return };
    let got = got.as_object().unwrap_or_else(|| panic!("{at}"));
    for (name, want) in want {
        let at = format!("{at}/{name}");
        let got = got.get(name).unwrap_or_else(|| panic!("no {at}"));
        assert_names(want, got, &at, more);
    }
    let own = got.keys().filter(|name| !want.contains_key(*name));
    more.extend(own.map(|name| format!("{at}/{name}")));
}

// req: API-001, API-009, RFT-006
#[test]
fn self_has_the_keys_of_a_server() {
    on_nodes(async |c, leader| {
        let own = common::own(&c, leader, HCL).await;
        let app = router(host(&c, leader).api.with_own(own));
        let got = body(&app, SELF).await;
        let mut want = recorded("agent-self", "self").body_of_answer();
        // ruling: M5-Q82: there is no xDS.
        want["xDS"]["SupportedProxies"] = json!({});
        let mut more = Vec::new();
        assert_names(&want, &got, "", &mut more);
        more.sort();
        // gossip.md §4: tags of unsu's own (rulings M4d-Q10, Q94, M13-Q16a).
        assert_eq!(
            more,
            [
                "/Config/unsu",
                "/Member/Tags/unsu",
                "/Member/Tags/unsu_group",
                "/Member/Tags/unsu_log",
                "/Stats/raft/log_store",
            ]
        );
        for (name, group) in got["Stats"].as_object().unwrap() {
            let mut values = group.as_object().unwrap().values();
            assert!(values.all(Value::is_string), "{name}");
        }

        let member = &got["Member"];
        let members = body(&app, MEMBERS).await;
        assert!(members.as_array().unwrap().contains(member));
        let build = member["Tags"]["build"].as_str().unwrap();
        assert_eq!(
            got["Config"],
            json!({
                "BindAddr": "192.0.2.1",
                "BuildDate": "0001-01-01T00:00:00Z",
                "Datacenter": "unsu-ref",
                "NodeID": support::node_uuid(leader).to_string(),
                "NodeName": format!("s{leader}"),
                "PrimaryDatacenter": "unsu-ref",
                "Revision": build.strip_prefix("2.1.1:").unwrap(),
                "Server": true,
                "Version": "2.1.1",
                "unsu": env!("CARGO_PKG_VERSION"),
            })
        );
        assert_eq!(member["Tags"]["id"], got["Config"]["NodeID"]);
        assert_eq!(got["DebugConfig"]["NodeID"], got["Config"]["NodeID"]);
        assert_eq!(got["Coord"]["Vec"].as_array().unwrap().len(), 8);
        assert_eq!(got["Meta"], want["Meta"]);
        assert_eq!(
            got["xDS"],
            json!({ "Port": -1, "Ports": { "Plaintext": -1, "TLS": -1 }, "SupportedProxies": {} })
        );

        // The values that are recorded and do not name a machine or a version.
        let (stats, recorded) = (&got["Stats"], &want["Stats"]);
        for group in ["agent", "consul", "raft", "serf_lan", "serf_wan"] {
            for (name, want) in recorded[group].as_object().unwrap() {
                let own = ["leader_addr", "latest_configuration", "members"];
                if !own.contains(&&**name) {
                    assert!(same(want, &stats[group][name]), "{group} {name}");
                }
            }
        }
        assert_eq!(stats["build"]["version"], "2.1.1");
        assert_eq!(stats["build"]["revision"], got["Config"]["Revision"]);
        assert_eq!(stats["runtime"]["os"], "linux");
        assert_eq!(stats["serf_lan"]["members"], "3");
        assert_eq!(stats["serf_wan"]["members"], "1");
        assert_eq!(stats["consul"]["leader_addr"], support::ip_addr(leader));
        let servers = c.all().into_iter().map(|i| {
            let (id, address) = (support::node_uuid(i), support::ip_addr(i));
            format!("{{Suffrage:Voter ID:{id} Address:{address}}}")
        });
        let servers = servers.collect::<Vec<_>>().join(" ");
        let raft = &stats["raft"];
        assert_eq!(raft["log_store"], "unsu-redb");
        assert_eq!(raft["latest_configuration"], format!("[{servers}]"));
        for name in ["applied_index", "commit_index", "last_log_index", "term"] {
            let n: u64 = raft[name].as_str().unwrap().parse().unwrap();
            assert!(n > 0, "{name}");
        }

        let follower = c.all().into_iter().find(|i| *i != leader).unwrap();
        let got = body(&host(&c, follower).app, SELF).await;
        let stats = &got["Stats"];
        assert_eq!(got["Member"]["Name"], format!("s{follower}"));
        assert_eq!(stats["raft"]["state"], "Follower");
        assert_eq!(stats["consul"]["leader"], "false");
        assert_eq!(stats["consul"]["leader_addr"], support::ip_addr(leader));
        assert_ne!(stats["raft"]["last_contact"], "0");
    });
}

// req: API-001, API-005, API-009
#[test]
fn members() {
    on_nodes(async |c, leader| {
        let app = host(&c, leader).app;
        let all = body(&app, MEMBERS).await;
        assert_eq!(names(&all), ["s1", "s2", "s3"]);
        let want = recorded("agent-self", "members-server").body_of_answer();
        for (i, member) in c.all().into_iter().zip(all.as_array().unwrap()) {
            let mut more = Vec::new();
            assert_names(&want[0], member, "", &mut more);
            assert_eq!(more, ["/Tags/unsu", "/Tags/unsu_group", "/Tags/unsu_log"]);
            let mut want = want[0].clone();
            want["Name"] = json!(format!("s{i}"));
            want["Addr"] = json!(turmoil::lookup(support::host(i)).to_string());
            want["Tags"] = member["Tags"].clone();
            assert_eq!(*member, want);
        }

        // http-api.md §9.26
        for path in [
            "?segment=_all",
            "?segment=",
            "?segment",
            "?wan",
            "?wan=",
            "?filter=",
            "?ns=x",
            "?dc=nope",
            "?partition=",
            "?index=abc&wait=abc&max_stale=abc",
            "?stale&consistent",
        ] {
            assert_eq!(body(&app, &format!("{MEMBERS}{path}")).await, all, "{path}");
        }
        let one = body(&app, &format!("{MEMBERS}?filter=Name%20==%20s2")).await;
        assert_eq!(one, json!([all[1]]));
        for (query, status, text) in [
            (
                "segment=x",
                500,
                "Network segments are not supported in this version of Consul",
            ),
            (
                "segment=x&wan&filter=Nope==1",
                500,
                "Network segments are not supported in this version of Consul",
            ),
            (
                "wan=1&segment=x",
                400,
                "Cannot provide a segment with wan=true",
            ),
            (
                "partition=x",
                400,
                "Invalid query parameter: \"partition\" - Partitions are a Consul Enterprise feature",
            ),
        ] {
            let got = refusal(&app, &format!("{MEMBERS}?{query}")).await;
            assert_eq!(got, (status, text.to_owned()), "{query}");
        }
        for step in ["members-filter-none", "members-filter-bad"] {
            assert_answer(&app, &recorded("agent-self", step)).await;
        }

        // unsu joins no WAN pool on its own (ruling M4d-Q14).
        let first = format!("{}:{SERF_WAN}", turmoil::lookup(support::host(leader)));
        for i in c.all() {
            if i != leader {
                let node = c.node(i).unwrap();
                let wan = node.membership().wan().unwrap();
                wan.join(std::slice::from_ref(&first)).await.unwrap();
            }
        }
        for wan in ["1", "0", "true", "false", "x"] {
            let wan = body(&app, &format!("{MEMBERS}?wan={wan}")).await;
            assert_eq!(names(&wan), ["s1.unsu-ref", "s2.unsu-ref", "s3.unsu-ref"]);
            assert_eq!(wan[0]["Port"], SERF_WAN);
        }
        // unsu's choice: not recorded.
        let all = body(&app, &format!("{MEMBERS}?wan=1&segment=_all")).await;
        assert_eq!(names(&all), ["s1.unsu-ref", "s2.unsu-ref", "s3.unsu-ref"]);
        for (filter, want) in [("s1.unsu-ref", 1), ("s1", 0)] {
            let path = format!("{MEMBERS}?wan=1&filter=Name%20==%20%22{filter}%22");
            assert_eq!(names(&body(&app, &path).await).len(), want, "{filter}");
        }

        let dead = c.all().into_iter().find(|i| *i != leader).unwrap();
        c.crash(dead);
        let mut status = json!(1);
        for _ in 0..600 {
            status = body(&app, MEMBERS).await[dead - 1]["Status"].clone();
            if status != 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(status, 4);
        let pool = &body(&app, SELF).await["Stats"]["serf_lan"];
        assert_eq!(
            (&pool["failed"], &pool["members"]),
            (&json!("1"), &json!("3"))
        );
    });
}

// req: API-009
#[test]
fn a_server_without_pools() {
    on_host("", async |host| {
        for path in [MEMBERS, "/v1/agent/members?wan=1"] {
            assert_eq!(body(&host.app, path).await, Value::Null, "{path}");
        }
        let got = body(&host.app, SELF).await;
        assert_eq!(
            (&got["Member"], &got["Coord"]),
            (&Value::Null, &Value::Null)
        );
        assert_eq!(got["Config"]["Version"], "2.1.1");
        assert_eq!(got["Stats"]["raft"]["state"], "Leader");
        // `ns` and `partition` are not read (http-api.md §9.26).
        for path in [SELF, HOST] {
            let query = "?ns=x&partition=x&dc=nope&index=abc&stale&consistent";
            body(&host.app, &format!("{path}{query}")).await;
        }
    });
}

// req: API-009, ARC-6
#[test]
fn the_routes_do_not_hold_the_pools() {
    let took = |with_api: bool| {
        let mut sim = support::sim(60);
        let opts = NodeOpts {
            n: 1,
            ..NodeOpts::default()
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        let (tx, rx) = std::sync::mpsc::channel();
        sim.client("test", async move {
            c.started().await?;
            c.wait_leader(&[1]).await?;
            let api = with_api.then(|| host(&c, 1));
            if let Some(host) = &api {
                assert_eq!(names(&body(&host.app, MEMBERS).await), ["s1"]);
                assert_eq!(body(&host.app, SELF).await["Member"]["Name"], "s1");
            }
            let steps = c.node(1).unwrap().shutdown_log();
            let start = tokio::time::Instant::now();
            c.shutdown_node(1, false).await?;
            tx.send(start.elapsed())?;
            // Else `pools: shared`.
            assert!(steps.lock().unwrap().iter().any(|s| s == "pools"));
            if let Some(host) = api {
                for path in [MEMBERS, "/v1/agent/members?wan=1"] {
                    assert_eq!(body(&host.app, path).await, Value::Null, "{path}");
                }
                assert_eq!(body(&host.app, SELF).await["Coord"], Value::Null);
            }
            Ok(())
        });
        sim.run().unwrap();
        rx.recv().unwrap()
    };
    assert!(took(true) <= took(false));
}

// req: SEC-004, API-009
#[test]
fn no_secret_leaves() {
    // `unsu-test-key-not-a-secret-00009`
    const KEY: &str = "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDk=";
    // Its bytes in hex, and as a list.
    let raw = b"unsu-test-key-not-a-secret-00009";
    let hex = raw.map(|b| format!("{b:02x}")).concat();
    let list = raw.map(|b| b.to_string());
    let forms = [
        KEY.trim_end_matches('=').to_owned(),
        "unsu-test-key".to_owned(),
        hex,
        list.join(","),
        "/private/".to_owned(),
    ];
    let mut sim = support::sim(60);
    let opts = NodeOpts {
        n: 1,
        hcl: format!("encrypt = \"{KEY}\""),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let node = c.node(1).unwrap();
        let dir = tempfile::tempdir()?;
        let secret = format!(
            r#"encrypt = "{KEY}"
            tls {{
                defaults {{ cert_file = "/c.pem" key_file = "/private/defaults.pem" }}
                internal_rpc {{ key_file = "/private/rpc.pem" }}
                https {{ key_file = "/private/https.pem" }}
            }}"#
        );
        for hcl in ["", &secret] {
            let config = support::config(dir.path(), "", hcl);
            assert_eq!(config.encrypt.is_some(), !hcl.is_empty());
            let app = router(Api::new(node.server().clone(), config, node.gossip()));
            for (path, status) in [
                (SELF, 200),
                (MEMBERS, 200),
                ("/v1/agent/members?wan=1", 200),
                ("/v1/agent/members?filter=Key==1", 500),
                (HOST, 200),
            ] {
                let a = get(&app, path).await;
                assert_eq!(a.status, status, "{path}");
                for form in &forms {
                    assert!(!a.text().contains(form), "{path}: {form}");
                }
            }
            let got = body(&app, SELF).await;
            assert_eq!(got["Stats"]["serf_lan"]["encrypted"], "true");
            let got = &got["DebugConfig"];
            for hidden in [
                &got["EncryptKey"],
                &got["TLS"]["InternalRPC"]["KeyFile"],
                &got["TLS"]["HTTPS"]["KeyFile"],
            ] {
                assert_eq!(hidden, "hidden");
            }
        }
        Ok(())
    });
    sim.run().unwrap();
}

/// The type of `v` as http-api.md §9.26 writes it.
fn kind(v: &Value) -> char {
    match v {
        Value::String(_) => 's',
        Value::Number(n) if n.is_u64() => 'i',
        Value::Number(_) => 'f',
        Value::Array(l) if l.iter().all(Value::is_string) => 'l',
        _ => '?',
    }
}

/// `got` has these names with their types. It says nothing of the values: they are this machine's.
fn assert_kinds(got: &Value, kinds: &[(char, &str)]) {
    let got = got.as_object().unwrap();
    let mut want = 0;
    for (want_kind, names) in kinds {
        for name in names.split_whitespace() {
            want += 1;
            let kind = got.get(name).map(kind);
            // A whole number has no point (http-api.md §9.26).
            let fits = kind == Some(*want_kind) || (*want_kind, kind) == ('f', Some('i'));
            assert!(fits, "{name}: {kind:?}");
        }
    }
    assert_eq!(got.len(), want);
}

// req: API-001, API-009
#[test]
fn the_host() {
    on_host("", async |host| {
        // http-api.md §7.6, §9.26
        let got = body(&host.app, HOST).await;
        let mut names: Vec<_> = got.as_object().unwrap().keys().collect();
        names.sort();
        let want = ["CPU", "CollectionTime", "Disk", "Errors", "Host", "Memory"];
        assert_eq!(names, want);
        assert_eq!(kind(&got["CollectionTime"]), 'i');
        assert!(got["Errors"].is_null());
        assert_kinds(
            &got["Memory"],
            &[
                ('f', "usedPercent"),
                (
                    'i',
                    "total available used free active inactive wired laundry buffers cached \
                     writeBack dirty writeBackTmp shared slab sreclaimable sunreclaim pageTables \
                     swapCached commitLimit committedAS highTotal highFree lowTotal lowFree \
                     swapTotal swapFree mapped vmallocTotal vmallocUsed vmallocChunk \
                     hugePagesTotal hugePagesFree hugePagesRsvd hugePagesSurp hugePageSize \
                     anonHugePages",
                ),
            ],
        );
        for cpu in got["CPU"].as_array().unwrap() {
            assert_kinds(
                cpu,
                &[
                    ('i', "cpu stepping cores cacheSize"),
                    ('f', "mhz"),
                    (
                        's',
                        "vendorId family model physicalId coreId modelName microcode",
                    ),
                    ('l', "flags"),
                ],
            );
        }
        assert_kinds(
            &got["Host"],
            &[
                ('i', "uptime bootTime procs"),
                (
                    's',
                    "hostname os platform platformFamily platformVersion kernelVersion kernelArch \
                     virtualizationSystem virtualizationRole hostId",
                ),
            ],
        );
        assert_eq!(got["Host"]["hostId"], "");
        assert_kinds(
            &got["Disk"],
            &[
                ('f', "usedPercent inodesUsedPercent"),
                ('s', "path fstype"),
                ('i', "total free used inodesTotal inodesUsed inodesFree"),
            ],
        );
        let config = body(&host.app, SELF).await;
        assert_eq!(got["Disk"]["path"], config["DebugConfig"]["DataDir"]);
    });
}

// req: API-001
#[test]
fn only_get() {
    on_host("", async |host| {
        for (scenario, step) in [
            ("agent-self", "self-put"),
            ("agent-self", "host-put"),
            ("agent-node", "members-post"),
        ] {
            assert_answer(&host.app, &recorded(scenario, step)).await;
        }
        for path in [SELF, MEMBERS, HOST] {
            for method in ["PUT", "POST", "DELETE", "HEAD"] {
                let a = send(&host.app, request(method, path)).await;
                assert_eq!(a.status, 405, "{method} {path}");
                assert_eq!(a.header("allow"), Some("OPTIONS,GET"), "{method} {path}");
            }
        }
        // ruling: M5-Q4
        assert_eq!(get(&host.app, "/v1/agent/self/").await.status, 404);
    });
}

// req: API-007 (ruling M13-Q9)
#[test]
fn a_stopped_pool_answers_500() {
    let mut sim = support::sim(120);
    let opts = NodeOpts {
        n: 1,
        hcl: common::DC.to_owned(),
        ..NodeOpts::default()
    };
    let c = Cluster::start_nodes(&mut sim, &opts);
    sim.client("test", async move {
        c.started().await?;
        c.wait_leader(&[1]).await?;
        let host = Host::new(&c, 1, common::DC);
        let join = "/v1/agent/join/192.0.2.1";
        c.shutdown_node(1, true).await?;
        // unsu texts
        for (method, path, why) in [
            ("PUT", join, "unsu: this agent has no such gossip pool"),
            (
                "PUT",
                "/v1/agent/force-leave/x",
                "unsu: this agent has no such gossip pool",
            ),
            (
                "PUT",
                "/v1/agent/leave",
                "unsu: this API has no process of its own",
            ),
            (
                "GET",
                "/v1/agent/monitor",
                "unsu: this API has no process of its own",
            ),
        ] {
            let a = send(&host.app, request(method, path)).await;
            assert_eq!((a.status.as_u16(), a.text()), (500, why), "{path}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// req: API-007
#[test]
fn a_join_has_an_end() {
    on_nodes(|c, _| async move {
        let app = host(&c, 1).app;
        // It takes connections and never says a word.
        let silent = turmoil::net::TcpListener::bind(("0.0.0.0", 9))
            .await
            .unwrap();
        tokio::spawn(async move {
            let mut kept = Vec::new();
            while let Ok(stream) = silent.accept().await {
                kept.push(stream);
            }
        });
        let silent = format!("/v1/agent/join/{}:9", turmoil::lookup("test"));
        let start = tokio::time::Instant::now();
        let ask = |path: String, after: u64| {
            let app = app.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(after)).await;
                let a = send(&app, request("PUT", &path)).await;
                (
                    a.status.as_u16(),
                    a.text().to_owned(),
                    start.elapsed().as_secs(),
                )
            })
        };
        // One after the other, 10 s each: the last would begin at 30 s and have its answer at 40 s.
        let first: Vec<_> = (0..3).map(|_| ask(silent.clone(), 0)).collect();
        let last = ask(silent, 5);
        let good = support::ip_addr(2).replace(&format!(":{}", support::PORT), "");
        let good = ask(format!("/v1/agent/join/{good}"), 34);
        let mut ends = Vec::new();
        for join in first {
            let (status, text, end) = join.await.unwrap();
            assert_eq!(status, 500);
            assert!(text.starts_with("1 error occurred:"), "{text}");
            ends.push(end);
        }
        ends.sort_unstable();
        assert_eq!(ends, [10, 20, 30]);
        let (status, text, end) = last.await.unwrap();
        assert_eq!((status, end), (500, 35));
        assert!(
            text.starts_with("unsu: the join was stopped after 30 s"),
            "{text}"
        );
        assert!(text.ends_with(" 0 more members were found"), "{text}");
        // That let go of the pool.
        assert_eq!(good.await.unwrap(), (200, String::new(), 35));
    });
}

const METRICS: &str = "/v1/agent/metrics";

/// The entries of `kind` with this name.
fn named<'a>(shown: &'a Value, kind: &str, name: &str) -> Vec<&'a Value> {
    let all = shown[kind].as_array().unwrap().iter();
    all.filter(|m| m["Name"] == name).collect()
}

// req: API-009 (agent-operations.md §5)
#[test]
fn a_path_is_a_template() {
    on_host("", async |host| {
        for i in 0..2_000 {
            for path in ["kv", "health/node", "catalog/service"] {
                get(&host.app, &format!("/v1/{path}/name-{i}?token=test-{i}")).await;
            }
            let r = request(&format!("M{i}"), &format!("/v1/session/info/{i}"));
            assert_eq!(send(&host.app, r).await.status, 405);
            get(&host.app, &format!("/v1/nope/{i}")).await;
        }
        let a = get(&host.app, METRICS).await;
        assert_eq!(a.header("content-type"), Some("application/json"));
        let shown = a.json();
        let http = named(&shown, "Samples", "consul.api.http");
        let labels: BTreeSet<_> = http.iter().map(|m| m["Labels"].to_string()).collect();
        let want = [
            ("GET", "v1_catalog_service_"),
            ("GET", "v1_health_node_"),
            ("GET", "v1_kv_"),
            ("OTHER", "v1_session_info_"),
        ];
        let want = want.map(|(method, path)| json!({"method": method, "path": path}).to_string());
        assert_eq!(labels, BTreeSet::from(want));
        assert!(http.iter().all(|m| m["Count"] == 2_000), "{shown}");
        // One for each read of a server; the 404 of a key is one too.
        let rpc = named(&shown, "Counters", "consul.client.rpc");
        assert_eq!(rpc[0]["Count"], 6_000);
    });
}

// req: API-009 (agent-operations.md §5; `fixtures/server/m13/logs/e2metrics-1.txt`)
#[test]
fn prometheus_only_with_retention() {
    let json = "application/json";
    let text = "text/plain; version=0.0.4; charset=utf-8; escaping=underscores";
    let off = "Prometheus is not enabled since its retention time is not positive";
    for retention in [None, Some("1h")] {
        let hcl = retention.map(|time| {
            format!("telemetry {{ prometheus_retention_time = {time:?} disable_hostname = true }}")
        });
        on_host(&hcl.unwrap_or_default(), async move |host| {
            unsu_telemetry::metrics::gauge("test.gauge", unsu_telemetry::metrics::NONE, 4.0);
            for (format, accept, is_prometheus) in [
                ("?format=prometheus", "", true),
                ("?format=Prometheus", "", false),
                ("", "", false),
                ("?format=prometheus", "application/openmetrics-text", true),
                ("?format=Prometheus", "application/openmetrics-text", true),
                ("", "application/openmetrics-text; version=1.0.0,*/*", true),
            ] {
                let mut r = request("GET", &format!("{METRICS}{format}"));
                if !accept.is_empty() {
                    r.headers_mut().insert("accept", accept.parse().unwrap());
                }
                let a = send(&host.app, r).await;
                let what = format!("{retention:?} {format} {accept}");
                assert_eq!(a.status, 200, "{what}");
                let (kind, reason) = (a.header("content-type"), a.header("x-consul-reason"));
                if !is_prometheus {
                    assert_eq!((kind, reason), (Some(json), None), "{what}");
                    let host = unsu_sys::host_name();
                    let name = match retention {
                        None => format!("consul.{host}.test.gauge"),
                        Some(_) => "consul.test.gauge".to_owned(),
                    };
                    assert_eq!(named(&a.json(), "Gauges", &name)[0]["Value"], 4, "{what}");
                } else if retention.is_none() {
                    let empty = Some("application/json; charset=utf-8");
                    assert_eq!((kind, reason, a.text()), (empty, Some(off), ""), "{what}");
                } else {
                    assert_eq!((kind, reason), (Some(text), None), "{what}");
                    assert!(a.text().contains("\nconsul_test_gauge 4\n"), "{}", a.text());
                }
            }
            for path in [METRICS, "/v1/agent/metrics/stream"] {
                let a = send(&host.app, request("PUT", path)).await;
                assert_eq!(
                    (a.status.as_u16(), a.header("allow")),
                    (405, Some("OPTIONS,GET"))
                );
            }
        });
    }
}

// req: API-009 (agent-operations.md §5)
#[test]
fn a_stream_gives_one_object_for_each_interval() {
    on_host("", async |host| {
        let open = async || {
            let r = request("GET", "/v1/agent/metrics/stream");
            host.app.clone().oneshot(r).await.unwrap()
        };
        let mut all = Vec::new();
        for _ in 0..16 {
            all.push(open().await);
        }
        assert_eq!(open().await.status(), 429);
        let mut stream = all.pop().unwrap();
        // None, as recorded.
        assert_eq!(stream.headers().get("content-type"), None);
        drop(all);
        assert_eq!(
            open().await.status(),
            200,
            "the one that was refused left no trace"
        );
        let next = async |stream: &mut Response<Body>| {
            let frame = timeout(Duration::from_secs(1), stream.body_mut().frame()).await;
            let text = frame.ok()?.unwrap().unwrap().into_data().unwrap();
            let text = String::from_utf8(text.to_vec()).unwrap();
            assert!(
                text.starts_with("{\n    \"Timestamp\": \"") && text.ends_with("\n}\n"),
                "{text}"
            );
            let shown: Value = serde_json::from_str(&text).unwrap();
            Some(shown["Timestamp"].as_str().unwrap()[11..19].to_owned())
        };
        unsu_telemetry::metrics::turn(1_003);
        assert_eq!(next(&mut stream).await, None, "the first is not over");
        unsu_telemetry::metrics::turn(1_010);
        assert_eq!(next(&mut stream).await.as_deref(), Some("00:16:40"));
        assert_eq!(next(&mut stream).await, None);
        // A slow reader gets the newest, once.
        for at in [1_020, 1_030, 1_040] {
            unsu_telemetry::metrics::turn(at);
        }
        assert_eq!(next(&mut stream).await.as_deref(), Some("00:17:10"));
        assert_eq!(next(&mut stream).await, None);
        // It ends with the API.
        host.api.stopping().cancel();
        assert!(stream.body_mut().frame().await.is_none());
    });
}
