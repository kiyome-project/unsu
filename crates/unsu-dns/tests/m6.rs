//! The recordings of `fixtures/dns/m6/`, sent to a server with the data that `probe.py` there
//! registers. A line that unsu answers in another way on purpose is named with its ruling.
#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]

mod common;

use common::recording::{Line, canon, load_m6};
use common::{client, dns_m6, on_m6, register};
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
