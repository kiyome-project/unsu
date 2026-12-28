//! The recordings of `fixtures/dns/m6/`, sent to a server with the data that `probe.py` there
//! registers. A line that unsu answers in another way on purpose is named with its ruling.
#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]

mod common;

use common::recording::{Line, canon, load_m6};
use common::support;
use common::{client, create_query, dns_m6, on_m6, on_three_m6, register};
use hickory_proto::op::{Message, ResponseCode};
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
