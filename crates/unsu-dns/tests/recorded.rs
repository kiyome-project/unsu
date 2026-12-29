//! The recordings of `fixtures/dns/`, sent to a server with their data.
#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]

mod common;

use std::path::Path;

use common::recording::{Recorded, canon, load};
use common::{client, dns, on_server, register, register_setup};
use hickory_proto::op::{Message, ResponseCode};
use serde_json::json;
use unsu_dns::Dns;

/// The files in `recorded/` without `ordering.jsonl`; all but the first are of a variant.
const FILES: [&str; 7] = [
    "queries",
    "variant-a4",
    "variant-both",
    "variant-passing",
    "variant-trunc",
    "variant-ttl",
    "variant-udp5",
];

/// The `dns_config` of a file's agent (dns.md §11).
fn config(file: &str) -> String {
    let Some(variant) = file.strip_prefix("variant-") else {
        return String::new();
    };
    let path = format!("../../fixtures/dns/variants/{variant}.hcl");
    let hcl = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(path)).unwrap();
    hcl[hcl.find("dns_config {").unwrap()..].to_owned()
}

/// Whether the servers of the recorded cluster are in the answer: SOA, NS, and `server-1` by its
/// address.
fn names_servers(r: &Recorded) -> bool {
    [" SOA ", " NS ", "11.240.89.10."]
        .iter()
        .any(|part| r.query.contains(part))
}

/// Instances of a Connect-native service, which wait for the mesh.
fn is_connect(r: &Recorded) -> bool {
    r.query.starts_with("nat.connect.")
}

async fn replay(dns: &Dns, r: &Recorded) -> Message {
    let is_tcp = r.query.split(' ').any(|word| word == "tcp");
    let reply = dns.answer(&r.request, client(), is_tcp).await;
    Message::from_vec(&reply.unwrap()).unwrap()
}

async fn assert_same(dns: &Dns, file: &str, r: &Recorded) {
    let got = replay(dns, r).await;
    // dns.md §9: which instances survive a cut is random.
    if r.query.ends_with(" subset") {
        let what = |m: &Message| {
            let sizes = [&m.answers, &m.authorities, &m.additionals].map(Vec::len);
            (m.metadata, m.queries.clone(), m.edns.clone(), sizes)
        };
        assert_eq!(what(&got), what(&r.response), "{file}: {}", r.query);
    } else {
        assert_eq!(canon(&got), canon(&r.response), "{file}: {}", r.query);
    }
}

// req: DNS-001, DNS-002, DNS-003, DNS-004
#[test]
fn the_recordings_replay() {
    on_server(async |server| {
        register_setup(&server).await;
        for file in FILES {
            let dns = dns(&server, &config(file));
            let mut same = 0;
            for r in load(file) {
                if names_servers(&r) {
                    // `soa_and_ns_replay`
                } else if is_connect(&r) {
                    let code = replay(&dns, &r).await.metadata.response_code;
                    assert_eq!(code, ResponseCode::NXDomain, "{}", r.query);
                } else {
                    assert_same(&dns, file, &r).await;
                    same += 1;
                }
            }
            assert_eq!(same, if file == "queries" { 165 } else { 37 }, "{file}");
        }
    });
}

// req: DNS-002, DNS-003
#[test]
fn soa_and_ns_replay() {
    on_server(async |server| {
        for i in 1..=3 {
            let (node, address) = (format!("server-{i}"), format!("10.89.240.1{i}"));
            let service = json!({"ID": "consul", "Service": "consul", "Port": 8300});
            let body = json!({"Node": node, "Address": address, "Service": service});
            register(&server, body).await;
        }
        for file in FILES {
            let dns = dns(&server, &config(file));
            let lines: Vec<_> = load(file).into_iter().filter(names_servers).collect();
            assert_eq!(
                lines.len(),
                if file == "queries" { 11 } else { 3 },
                "{file}"
            );
            for r in lines {
                assert_same(&dns, file, &r).await;
            }
        }
    });
}
