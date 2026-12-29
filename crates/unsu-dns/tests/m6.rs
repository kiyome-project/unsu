//! The recordings of `fixtures/dns/m6/`, sent to a server with the data that `probe.py` there
//! registers. A line that unsu answers in another way on purpose is named with its ruling.
#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]

mod common;

use common::recording::{Line, all_m6, canon, load_m6};
use common::support;
use common::{client, create_query, dns_m6, on_m6, on_three_m6, register};
use hickory_proto::op::{Message, ResponseCode};
use hickory_proto::rr::{RData, Record, RecordType};
use serde_json::{Value, json};
use unsu_dns::Dns;
use unsu_server::Server;

/// A node, with `service` on it unless that is null, as `reg` in `probe.py`.
async fn reg(server: &Server, node: &str, address: &str, service: Value, more: Value) {
    let mut body = json!({"Node": node, "Address": address});
    if !service.is_null() {
        body["Service"] = service;
    }
    if let Value::Object(more) = more {
        body.as_object_mut().unwrap().extend(more);
    }
    register(server, body).await;
}

fn service(name: &str) -> Value {
    json!({"ID": name, "Service": name, "Port": 80})
}

async fn answer(dns: &Dns, line: &Line) -> Option<Message> {
    let reply = dns.answer(&line.request, client(), line.is_tcp()).await?;
    Some(Message::from_vec(&reply).unwrap())
}

/// The answer is the recorded one, or none.
async fn assert_same(dns: &Dns, line: &Line) {
    let got = answer(dns, line).await.map(|m| canon(&m));
    let want = line.response.as_ref().map(canon);
    assert_eq!(want.is_some(), line.has_reply(), "{}", line.query);
    assert_eq!(got, want, "{} {}", line.agent, line.query);
}

// req: DNS-004, SEC-007
#[test]
fn odd_packets() {
    on_m6(async |server| {
        let meta = json!({"NodeMeta": {"rack": "r1"}});
        reg(&server, "web-1", "10.9.0.1", service("web"), meta).await;
        let dns = dns_m6(&server, "");
        let (mut same, mut kept) = (0, 0);
        for line in load_m6("f4") {
            let query = line.query.rsplit_once(' ').unwrap().0;
            let code = match query {
                // ruling: M6-Q32
                "opcode=4" => ResponseCode::NotImp,
                // ruling: M6-Q32: the node is not there, whatever the type.
                q if q.ends_with("-missing") && q != "type=252-missing" => ResponseCode::NXDomain,
                // hickory-proto takes no pointer forward: no name at all, where Consul reads the root.
                "pointer-forward" => ResponseCode::FormErr,
                // Consul's OPT names 1232 bytes here, and 4096 in all other replies.
                "two-opt" => ResponseCode::NoError,
                _ => {
                    assert_same(&dns, &line).await;
                    same += 1;
                    continue;
                }
            };
            let m = answer(&dns, &line).await.unwrap();
            assert_eq!(m.metadata.response_code, code, "{query}");
            kept += 1;
        }
        assert_eq!((same, kept), (281, 42));
    });
}

// req: DNS-004, SEC-007
#[test]
fn edns_versions_flags_and_options() {
    on_m6(async |server| {
        reg(&server, "one-0", "10.9.5.1", service("one"), Value::Null).await;
        let dns = dns_m6(&server, "");
        let mut same = 0;
        for mut line in load_m6("f2").into_iter().filter(|l| l.case == "opt") {
            // ruling: M6-Q32: a client-subnet option does not come back.
            if line.query.ends_with(" ecs") {
                let edns = line.response.as_mut().and_then(|m| m.edns.as_mut());
                if let Some(edns) = edns {
                    edns.options_mut()
                        .remove(hickory_proto::rr::rdata::opt::EdnsCode::Subnet);
                }
            }
            assert_same(&dns, &line).await;
            same += 1;
        }
        assert_eq!(same, 66);
    });
}

// req: DNS-003, DNS-004
#[test]
fn without_a_leader() {
    on_three_m6(async |t| {
        let server = &t.leader;
        reg(server, "web-1", "10.9.0.1", service("web"), Value::Null).await;
        let query = json!({"Name": "web-pq", "Service": {"Service": "web"}});
        create_query(server, query).await;
        t.converged().await;
        t.cut_off();
        let metrics = t.follower.metrics();
        let none = || metrics.borrow().current_leader.is_none();
        support::wait_until("no leader", none).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        // All at once, as each waits.
        let mut answers = Vec::new();
        for line in load_m6("f5").into_iter().filter(|l| l.case == "no-leader") {
            let dns = dns_m6(
                &t.follower,
                match &*line.agent {
                    "nostale1" => "dns_config { allow_stale = false }",
                    "max1s1" => "dns_config { max_stale = \"1s\" }",
                    _ => "",
                },
            );
            answers.push(tokio::spawn(async move {
                let m = answer(&dns, &line).await.unwrap();
                (line, m)
            }));
        }
        let (mut same, mut kept) = (0, 0);
        for answer in answers {
            let (line, m) = answer.await.unwrap();
            let is_strict = line.agent != "def1";
            // The names of the servers are in `tests/recorded.rs`.
            if !is_strict && line.query.starts_with("consul ") {
                continue;
            }
            if is_strict && line.query.starts_with("consul NS") {
                // ruling: M6-Q33: a failure, where Consul has an empty answer.
                assert_eq!(m.metadata.response_code, ResponseCode::ServFail);
                kept += 1;
            } else if line.agent == "nostale1" && line.query.starts_with("1.0.9.10.") {
                // ruling: M6-Q14: from the state of the server, where Consul says NXDOMAIN.
                assert_eq!(m.metadata.response_code, ResponseCode::NoError);
                kept += 1;
            } else {
                let want = line.response.as_ref().unwrap();
                assert_eq!(canon(&m), canon(want), "{} {}", line.agent, line.query);
                same += 1;
            }
        }
        assert_eq!((same, kept), (37, 3));
    });
}

// req: DNS-001, DNS-002, DNS-006
#[test]
fn domains() {
    on_m6(async |server| {
        reg(&server, "web-1", "10.9.0.1", service("web"), Value::Null).await;
        let mut own = service("web");
        own["Address"] = json!("10.9.1.2");
        reg(&server, "web-2", "10.9.0.2", own, Value::Null).await;
        reg(
            &server,
            "agent",
            "10.89.222.1",
            service("consul"),
            Value::Null,
        )
        .await;
        let mut same = 0;
        // As in `run.sh`. `root`, `empty` and `bad` do not start here (ruling: M6-Q26).
        for (agent, number, hcl) in [
            ("mixed", 11, "domain = \"Example.Org\""),
            ("mixeddot", 12, "domain = \"Example.Org.\""),
            ("alt", 13, "alt_domain = \"Alt.Test\""),
            (
                "altdot",
                14,
                "domain = \"example.org\"\nalt_domain = \"alt.test.\"",
            ),
            ("altsame", 17, "alt_domain = \"consul\""),
        ] {
            let dns = dns_m6(&server, hcl);
            // Each agent of the recording was a server with a name of its own.
            let named = |line: String| {
                line.replace(&format!("\"{agent}.node."), "\"agent.node.")
                    .replace(&format!("10.89.222.{number})"), "10.89.222.1)")
            };
            let lines = load_m6("f8").into_iter();
            for line in lines.filter(|l| l.case == "domain" && l.agent == agent) {
                let mut got = canon(&answer(&dns, &line).await.unwrap());
                let want = canon(line.response.as_ref().unwrap()).into_iter();
                let mut want: Vec<_> = want.map(named).collect();
                got.sort();
                want.sort();
                assert_eq!(got, want, "{agent} {}", line.query);
                same += 1;
            }
        }
        assert_eq!(same, 215);
    });
}

/// `reg` with an instance of `name`, as `s` in `probe.py`; `more` goes into the service.
async fn put(server: &Server, node: &str, address: &str, name: &str, i: u8, more: Value) {
    let mut own = json!({"ID": format!("{name}-{i}"), "Service": name, "Port": 80});
    if let Value::Object(more) = more {
        own.as_object_mut().unwrap().extend(more);
    }
    reg(server, node, address, own, Value::Null).await;
}

/// The data of `f12` in `probe.py`.
async fn sets(server: &Server) {
    let own = |address: &str| json!({"Address": address});
    let port = |port: u16| json!({"Port": port});
    put(server, "sa-1", "10.9.9.1", "same", 1, own("10.9.9.100")).await;
    put(server, "sa-2", "10.9.9.2", "same", 2, own("10.9.9.100")).await;
    for i in 1..=2_u8 {
        let both = json!({"Port": 80 + i, "Address": "10.9.9.101"});
        put(server, "sa-3", "10.9.9.3", "sameport", i, both).await;
    }
    put(server, "tw-1", "10.9.9.4", "twice", 1, port(81)).await;
    put(server, "tw-1", "10.9.9.4", "twice", 2, port(82)).await;
    put(server, "tw-1", "10.9.9.4", "twiceport", 1, port(81)).await;
    put(server, "tw-1", "10.9.9.4", "twiceport", 2, port(81)).await;
    for i in 0..5 {
        let (node, address) = (format!("du-{i}"), format!("10.9.9.{}", 50 + i));
        let own = own(&format!("10.9.9.{}", 120 + i % 2));
        put(server, &node, &address, "dup5", i, own).await;
    }
    for (node, address, name, i, more) in [
        ("mx-1", "10.9.9.5", "mixed", 1, Value::Null),
        ("mx-2", "host.example.com", "mixed", 2, Value::Null),
        ("ho-1", "one.example.com", "hosts", 1, Value::Null),
        ("ho-2", "two.example.com", "hosts", 2, Value::Null),
        ("ho-3", "two.example.com", "hosts", 3, Value::Null),
        ("sh-1", "10.9.9.6", "svchost", 1, own("svc.example.com")),
        ("sh-2", "10.9.9.7", "svcdot", 1, own("svc.example.com.")),
        ("sh-3", "10.9.9.8", "svcself", 1, own("mx-1.node.consul")),
        ("sh-4", "10.9.9.9", "svcbad", 1, own("not a name")),
        ("sh-5", "10.9.9.10", "svcport", 1, own("10.9.9.200:80")),
        ("both-4", "10.9.9.11", "both", 1, Value::Null),
        ("both-6", "fd00::9:1", "both", 2, Value::Null),
        ("both-h", "both.example.com", "bothhost", 3, Value::Null),
        ("both-4", "10.9.9.11", "bothhost", 1, Value::Null),
        ("both-6", "fd00::9:1", "bothhost", 2, Value::Null),
        ("map-6", "::ffff:10.9.9.12", "mapped", 1, Value::Null),
    ] {
        put(server, node, address, name, i, more).await;
    }
    let tagged = json!({"TaggedAddresses":
        {"lan_ipv6": "fd00::9:2", "lan_ipv4": "10.9.9.14", "wan": "203.0.113.5"}});
    reg(server, "tag-6", "10.9.9.13", service("tagged"), tagged).await;
    for name in ["mixed", "same"] {
        let query = json!({"Name": format!("{name}-pq"), "Service": {"Service": name}});
        create_query(server, query).await;
    }
}

/// An answer as `seen-in-60` has it: the answers, how many authorities, the additional records.
fn seen(m: &Message) -> Value {
    let lines = |records: &[Record]| {
        let line = |r: &Record| {
            let data = match &r.data {
                RData::SRV(srv) => srv.target.to_string(),
                data => data.to_string(),
            };
            format!("{} {data}", r.record_type())
        };
        let mut lines: Vec<_> = records.iter().map(line).collect();
        lines.sort();
        lines
    };
    json!([
        lines(&m.answers),
        m.authorities.len(),
        lines(&m.additionals)
    ])
}

// req: DNS-002, DNS-004
#[test]
fn shared_addresses_and_host_names() {
    on_m6(async |server| {
        sets(&server).await;
        let dns = dns_m6(&server, "");
        let (mut same, mut random, mut kept) = (0, 0, 0);
        for mut line in load_m6("f12").into_iter().filter(|l| l.response.is_some()) {
            let mut words = line.query.split(' ');
            let service = words.next().unwrap().split('.').next().unwrap().to_owned();
            let kind = words.next().unwrap();
            // The type `CNAME` finds no address, whatever it is.
            let is_odd = match &*service {
                // ruling: M6-Q36: a name of its own domain is not looked up,
                "svcself" => true,
                // and what is no address and no host name gives no record.
                "svcbad" | "svcport" => {
                    let m = answer(&dns, &line).await.unwrap();
                    assert_eq!(m.metadata.response_code, ResponseCode::NoError);
                    assert_eq!((m.answers.len(), m.authorities.len()), (0, 1));
                    kept += 1;
                    continue;
                }
                _ => false,
            };
            let m = line.response.as_mut().unwrap();
            if is_odd {
                m.additionals.clear();
                m.answers.truncate(1);
                kept += 1;
            } else if line.json["subset"] == true {
                // Which of the five came is random.
                let got = answer(&dns, &line).await.unwrap();
                let want = line.response.unwrap();
                let counts =
                    |m: &Message| [&m.answers, &m.authorities, &m.additionals].map(Vec::len);
                assert_eq!(counts(&got), counts(&want), "{service} {kind}");
                random += 1;
                continue;
            } else {
                same += 1;
            }
            assert_same(&dns, &line).await;
        }
        assert_eq!((same, random, kept), (127, 5, 30));
        // The answers of 60 queries.
        let mut lines = 0;
        for line in all_m6("f12")
            .into_iter()
            .filter(|l| l["case"] == "seen-in-60")
        {
            let query = line["query"].as_str().unwrap();
            let (name, kind) = query.strip_suffix(" udp").unwrap().split_once(' ').unwrap();
            let request = common::query(name, kind.parse().unwrap());
            let mut got = Vec::new();
            for _ in 0..60 {
                let reply = dns.answer(&request, client(), false).await.unwrap();
                let one = seen(&Message::from_vec(&reply).unwrap());
                if !got.contains(&one) {
                    got.push(one);
                }
            }
            got.sort_by_key(Value::to_string);
            assert_eq!(Value::Array(got), line["seen"], "{query}");
            lines += 1;
        }
        assert_eq!(lines, 20);
    });
}

// req: DNS-002
#[test]
fn weights_and_ports() {
    on_m6(async |server| {
        let w = |passing: i64, warning: i64| json!({"Passing": passing, "Warning": warning});
        let check = |status: &str, service: &str| {
            json!({"CheckID": format!("c{status}"), "Name": "c", "Status": status,
                "ServiceID": service})
        };
        let table = [
            ("plain", Value::Null, 80, vec![]),
            ("passing", w(5, 2), 80, vec![check("passing", "x")]),
            ("warning", w(5, 2), 80, vec![check("warning", "x")]),
            ("node-warning", w(5, 2), 80, vec![check("warning", "")]),
            ("nochecks", w(5, 2), 80, vec![]),
            (
                "both-checks",
                w(5, 2),
                80,
                vec![check("passing", "x"), check("warning", "x")],
            ),
            ("zero", w(0, 0), 80, vec![]),
            ("zero-warning", w(3, 0), 80, vec![check("warning", "x")]),
            ("only-passing", json!({"Passing": 7}), 80, vec![]),
            ("big", w(65535, 1), 80, vec![]),
            ("too-big", w(65536, 1), 80, vec![]),
            ("huge", w(2_147_483_647, 1), 80, vec![]),
            ("negative", w(-1, 1), 80, vec![]),
            ("port0", Value::Null, 0, vec![]),
            ("port-big", Value::Null, 70000, vec![]),
            ("port-neg", Value::Null, -1, vec![]),
        ];
        for (i, (name, weights, port, checks)) in table.into_iter().enumerate() {
            let own = json!({"ID": "x", "Service": name, "Port": port, "Weights": weights});
            let address = format!("10.9.10.{}", i + 1);
            let checks = json!({"Checks": checks});
            reg(&server, &format!("w-{i:02}"), &address, own, checks).await;
        }
        let query = json!({"Name": "w-pq", "Service": {"Service": "warning"}});
        create_query(&server, query).await;
        let dns = dns_m6(&server, "");
        let lines = load_m6("f13");
        assert_eq!(lines.len(), 18);
        for line in lines {
            assert_same(&dns, &line).await;
        }
    });
}

// req: DNS-001, DNS-002
#[test]
fn names_of_addresses() {
    on_m6(async |server| {
        let own = |address: &str| json!({"Address": address});
        for node in ["zz-first", "aa-second", "mm-third"] {
            reg(&server, node, "10.9.11.1", Value::Null, Value::Null).await;
        }
        for (node, address, name, more) in [
            ("n-node", "10.9.11.2", "other", Value::Null),
            ("n-holder", "10.9.11.3", "svc-on-node", own("10.9.11.2")),
            ("n-holder", "10.9.11.3", "zsvc", own("10.9.11.4")),
            ("n-holder2", "10.9.11.5", "asvc", own("10.9.11.4")),
            ("n-holder2", "10.9.11.5", "own", own("10.9.11.5")),
            ("h-node", "host.example.com", "hsvc", own("10.9.11.6")),
            ("h-node2", "10.9.11.7", "hsvc2", own("svc.example.com")),
            ("Upper-Node", "10.9.11.8", "Upper-Svc", own("10.9.11.9")),
            ("six", "fd00::b:1", "sixs", own("fd00::b:2")),
        ] {
            put(&server, node, address, name, 0, more).await;
        }
        reg(
            &server,
            "six-long",
            "fd00:0:0:0:0:0:b:3",
            Value::Null,
            Value::Null,
        )
        .await;
        let critical = json!({"Checks": [{"CheckID": "c", "Name": "c", "Status": "critical"}]});
        let mut own_service = service("critsvc");
        own_service["Address"] = json!("10.9.11.21");
        reg(&server, "crit", "10.9.11.20", own_service, critical).await;
        let mut own_service = service("tagsvc");
        own_service["TaggedAddresses"] = json!({"wan": {"Address": "10.9.11.23", "Port": 1}});
        let tagged = json!({"TaggedAddresses": {"wan": "10.9.11.24"}});
        reg(&server, "tagged", "10.9.11.22", own_service, tagged).await;

        let mut same = 0;
        for line in load_m6("f14") {
            match &*line.case {
                "ptr-after-deregister" => common::deregister(&server, "aa-second").await,
                "ptr-third-service" => {
                    put(
                        &server,
                        "a-holder",
                        "10.9.11.30",
                        "msvc",
                        0,
                        own("10.9.11.4"),
                    )
                    .await;
                }
                "ptr-two-on-one-node" => {
                    put(
                        &server,
                        "a-holder",
                        "10.9.11.30",
                        "bsvc",
                        0,
                        own("10.9.11.4"),
                    )
                    .await;
                }
                _ => {}
            }
            // A new one each time, as the names may be a second old (ruling: M6-Q14).
            assert_same(&dns_m6(&server, ""), &line).await;
            same += 1;
        }
        assert_eq!(same, 55);
    });
}

// req: DNS-001, DNS-002
#[test]
fn odd_labels() {
    on_m6(async |server| {
        let (long63, long64, long200) = ("l".repeat(63), "m".repeat(64), "a".repeat(200));
        let nodes = [
            "plain",
            "dot.ted",
            "under_score",
            "-dash-",
            "sp ace",
            "UPPER",
            "ümlaut",
            &long63,
            &long64,
            &long200,
            "star*",
            "1.2.3.4",
        ];
        for (i, node) in nodes.iter().enumerate() {
            let own = json!({"ID": "on", "Service": format!("on{i}"), "Port": 80});
            let meta = json!({"NodeMeta": {"n": i.to_string()}});
            reg(&server, node, &format!("10.9.6.{}", i + 1), own, meta).await;
        }
        let (s63, t64) = ("s".repeat(63), "t".repeat(64));
        let services = [
            "Mixed",
            "svc.dot",
            "under_svc",
            "ünicode",
            &s63,
            &t64,
            "_lead",
            "web",
        ];
        for (i, name) in services.iter().enumerate() {
            let own = json!({"ID": name, "Service": name, "Port": 80,
                "Address": format!("10.9.8.{}", i + 1),
                "Tags": ["Primary", "a.b", "v1", "ütag", "_under", "b"]});
            let (node, address) = (format!("holder-{i}"), format!("10.9.7.{}", i + 1));
            reg(&server, &node, &address, own, Value::Null).await;
        }
        let own = json!({"ID": "x", "Service": "web", "Port": 81, "Address": "10.9.8.99",
            "Tags": ["other"]});
        reg(&server, "tag-x", "10.9.7.99", own, Value::Null).await;
        let dns = dns_m6(&server, "");
        let (mut same, mut kept) = (0, 0);
        for line in load_m6("f11") {
            // As `probe.py` registers them between its queries.
            if line.query.starts_with("beside.") && line.query.contains(" A ") {
                reg(&server, "plain", "10.9.6.1", service("beside"), Value::Null).await;
                reg(&server, &long64, "10.9.6.9", service("beside"), Value::Null).await;
            } else if line.query.starts_with("ownaddr.") {
                let mut own = service("ownaddr");
                own["Address"] = json!("10.9.6.77");
                reg(&server, &long64, "10.9.6.9", own, Value::Null).await;
            }
            if line.has_reply() {
                assert_same(&dns, &line).await;
                same += 1;
                continue;
            }
            // ruling: M6-Q36: where a name of more than 63 bytes leaves Consul without a reply, the
            // SRV points to the address, and the address has no name.
            let m = answer(&dns, &line).await.unwrap();
            if line.query.contains(" SRV ") {
                assert_eq!(m.metadata.response_code, ResponseCode::NoError);
                assert_eq!(
                    m.answers.len(),
                    1 + usize::from(line.query.starts_with("beside."))
                );
            } else {
                assert_eq!(m.metadata.response_code, ResponseCode::NXDomain);
            }
            kept += 1;
        }
        assert_eq!((same, kept), (122, 6));
    });
}
/// What `run.sh` gives `agent` as `-hcl`.
fn hcl(agent: &str) -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/dns/m6/run.sh");
    let script = std::fs::read_to_string(path).unwrap();
    let start = format!("agent {agent} ");
    let line = script
        .lines()
        .find(|l| l.trim().starts_with(&start))
        .unwrap();
    let (_, hcl) = line.split_once(" -hcl '").unwrap();
    hcl.strip_suffix('\'').unwrap().to_owned()
}

// req: DNS-003
#[test]
fn ttls() {
    on_m6(async |server| {
        let services = [
            "web", "webapp", "WEB2", "api", "api-v1", "frac", "sub", "neg", "other",
        ];
        for (i, name) in (1..).zip(services) {
            let own = json!({"Service": name, "Port": 80, "Address": format!("10.9.4.{i}")});
            let more = json!({"NodeMeta": {"k": "v"}});
            let address = format!("10.9.3.{i}");
            reg(&server, &format!("t-{name}"), &address, own, more).await;
            let query = json!({"Name": format!("q-{name}"), "Service": {"Service": name}});
            create_query(&server, query).await;
        }
        for ttl in ["0s", "1500ms", "400ms", "7s"] {
            let name = format!("own-{ttl}");
            let query = json!({"Name": name, "Service": {"Service": "web"}, "DNS": {"TTL": ttl}});
            create_query(&server, query).await;
        }
        let (mut same, mut kept) = (0, 0);
        for mut line in load_m6("f10").into_iter().filter(|l| l.case == "ttl") {
            // The servers are in `domains`.
            if line.query.starts_with("consul ") {
                continue;
            }
            // ruling: M6-Q35: a key counts whatever its case, and so does the service of a query.
            let own = match (&*line.agent, line.query.split('.').next().unwrap()) {
                ("ttl-star", "web" | "WEB" | "_web" | "q-web" | "q-WEB") => Some(2),
                ("ttl-star", "q-web2") => Some(1),
                ("ttl-two", "q-web2") => Some(15),
                _ => None,
            };
            let m = line.response.as_mut().unwrap();
            let mut is_kept = false;
            for r in m.answers.iter_mut().chain(&mut m.additionals) {
                // ruling: M6-Q35: a negative one is 0.
                let ttl = own.unwrap_or(if r.ttl > 1 << 31 { 0 } else { r.ttl });
                is_kept |= ttl != r.ttl;
                r.ttl = ttl;
            }
            let dns = dns_m6(&server, &hcl(&line.agent));
            assert_same(&dns, &line).await;
            if is_kept {
                kept += 1;
            } else {
                same += 1;
            }
        }
        assert_eq!((same, kept), (122, 46));
    });
}

// req: DNS-001, PQ-001
#[test]
fn which_query_wins() {
    on_m6(async |server| {
        let marks = [
            "exact",
            "longer",
            "short",
            "catchall",
            "regexp",
            "regexp-other",
            "session-a",
        ];
        for (i, mark) in (1..).zip(marks) {
            let (node, address) = (format!("m-{mark}"), format!("10.9.12.{i}"));
            let own = service(&format!("svc-{mark}"));
            reg(&server, &node, &address, own, Value::Null).await;
        }
        let create = async |name: &str, service: &str, template: Value| {
            let query =
                json!({"Name": name, "Service": {"Service": service}, "Template": template});
            create_query(&server, query).await;
        };
        let prefix = || json!({"Type": "name_prefix_match"});
        create("geo-db-main", "svc-exact", json!({})).await;
        create("geo-db-", "svc-longer", prefix()).await;
        create("geo-", "svc-short", prefix()).await;
        create("", "svc-catchall", prefix()).await;
        let regexp = json!({"Type": "name_prefix_match", "Regexp": "^re-([a-z]+)$"});
        create("re-", "svc-regexp", regexp).await;
        create("Mix-", "svc-short", prefix()).await;
        let dns = dns_m6(&server, "");
        let mut same = 0;
        for line in load_m6("f17")
            .into_iter()
            .filter(|l| l.case == "precedence")
        {
            if line.query.starts_with("geo-db-later.") {
                create("geo-db-later", "svc-regexp", json!({})).await;
            }
            assert_same(&dns, &line).await;
            same += 1;
        }
        assert_eq!(same, 16);
    });
}

// req: DNS-001, PQ-001
#[test]
fn a_regexp_sees_the_name_in_lower_case() {
    // ruling: M6-Q39
    on_m6(async |server| {
        reg(&server, "n", "10.9.12.1", service("web"), Value::Null).await;
        let regexp = json!({"Type": "name_prefix_match", "Regexp": "^mix-([a-z]+)$"});
        let query =
            json!({"Name": "mix-", "Service": {"Service": "${match(1)}"}, "Template": regexp});
        create_query(&server, query).await;
        let dns = dns_m6(&server, "");
        for name in ["mix-web.query.consul", "MiX-wEb.Query.conSUL"] {
            let request = common::query(name, RecordType::A);
            let reply = dns.answer(&request, client(), true).await;
            let m = Message::from_vec(&reply.unwrap()).unwrap();
            let answers: Vec<_> = m.answers.iter().map(ToString::to_string).collect();
            assert_eq!(answers, [format!("{name}. 0 IN A 10.9.12.1")]);
        }
    });
}

// req: DNS-001, PQ-001
#[test]
fn queries_in_any_case() {
    on_m6(async |server| {
        for (i, name) in (1..).zip(["mixed", "lower", "web", "upper-first", "other"]) {
            let address = format!("10.9.18.{i}");
            reg(
                &server,
                &format!("q-{name}"),
                &address,
                service(name),
                Value::Null,
            )
            .await;
        }
        // The recording changes them only in case.
        for (name, service) in [("My-Q", "mixed"), ("web-pq", "web")] {
            create_query(
                &server,
                json!({"Name": name, "Service": {"Service": service}}),
            )
            .await;
        }
        let dns = dns_m6(&server, "");
        let lines = load_m6("f18");
        assert_eq!(lines.len(), 28);
        for line in lines {
            assert_same(&dns, &line).await;
        }
    });
}

// req: DNS-004, PQ-001
#[test]
fn near_is_the_order_of_the_answers() {
    on_m6(async |server| {
        let place = async |node: &str, address: &str, own: Value, x: f64| {
            reg(&server, node, address, own, Value::Null).await;
            let coord = json!({"Vec": [x, 0, 0, 0, 0, 0, 0, 0], "Error": 0.1, "Adjustment": 0,
                "Height": 0.00001});
            common::coordinate(&server, json!({"Node": node, "Coord": coord})).await;
        };
        // The address of the client of the recording.
        place("near-me", "10.89.222.50", Value::Null, 0.0).await;
        place("far-end", "10.9.14.99", Value::Null, 1.0).await;
        for (i, x) in [(1, 0.1), (2, 0.5), (3, 0.9)] {
            let (node, address) = (format!("line-{}", i - 1), format!("10.9.14.{i}"));
            place(&node, &address, service("line"), x).await;
        }
        for near in ["", "_ip", "far-end", "near-me", "nosuch"] {
            let name = format!("near-{}", if near.is_empty() { "unset" } else { near });
            let query = json!({"Name": name, "Service": {"Service": "line", "Near": near}});
            create_query(&server, query).await;
        }
        // They are written in batches.
        tokio::time::sleep(std::time::Duration::from_secs(12)).await;
        let dns = dns_m6(&server, "");
        // The orders of 30 answers, or that there were more than three.
        let orders = async |request: &[u8], client: &str| {
            let mut orders = std::collections::BTreeSet::new();
            for _ in 0..30 {
                let reply = dns.answer(request, client.parse().unwrap(), false).await;
                let m = Message::from_vec(&reply.unwrap()).unwrap();
                let order: Vec<_> = m.answers.iter().map(|r| r.data.to_string()).collect();
                orders.insert(order.join(" "));
            }
            if orders.len() < 4 {
                json!(orders)
            } else {
                json!("more than three")
            }
        };
        let (mut same, mut kept) = (0, 0);
        for line in load_m6("f17").into_iter().filter(|l| l.case == "near") {
            let mut want = line.json["orders_in_30"].clone();
            if line.query.starts_with("near-_ip.") && line.query.contains("ecs=") {
                // ruling: M6-Q38: a client-subnet option is not read.
                want = json!(["10.9.14.1 10.9.14.2 10.9.14.3"]);
                kept += 1;
            } else {
                same += 1;
            }
            let got = orders(&line.request, "10.89.222.50:5353").await;
            assert_eq!(got, want, "{}", line.query);
        }
        assert_eq!((same, kept), (13, 2));
        // From other addresses.
        let by_ip = common::query("near-_ip.query.consul", RecordType::A);
        for (client, want) in [
            ("10.9.14.99:53", json!(["10.9.14.3 10.9.14.2 10.9.14.1"])),
            (
                "[::ffff:10.9.14.99]:53",
                json!(["10.9.14.3 10.9.14.2 10.9.14.1"]),
            ),
            ("10.9.14.77:53", json!("more than three")),
        ] {
            assert_eq!(orders(&by_ip, client).await, want, "{client}");
        }
    });
}
