//! What `fuzz/fuzz_targets/dns_query.rs` runs: all that a packet passes but the lookup in the state.
#![allow(clippy::unwrap_used)] // no part of the product

use std::sync::LazyLock;

use hickory_proto::op::Message;
use hickory_proto::rr::RecordType;
use kiyome_core::Rng;
use unsu_config::{Dns, Source, Sources, load};
use unsu_structs::{CheckServiceNode, Node, NodeService};

use crate::answer::{Answering, Found, answer};
use crate::lookup::{Lookup, Zone, dns_name, lookup};
use crate::packet::{Read, encode, read};

/// The defaults, three of `fixtures/dns/variants/`, and what those leave out.
static CONFIGS: LazyLock<[Dns; 5]> = LazyLock::new(|| {
    [
        "",
        "udp_answer_limit = 5",
        "udp_answer_limit = 10\n a_record_limit = 6",
        "enable_truncate = true",
        "disable_compression = true\n service_ttl = { \"w*\" = \"10s\", \"web\" = \"20s\" }",
    ]
    .map(|dns| {
        let mut sources = Sources::default();
        let hcl = format!(
            "data_dir = \"/unused\"\n bind_addr = \"192.0.2.1\"\n dns_config {{\n{dns}\n}}"
        );
        sources.sources.push(Source::Hcl(hcl));
        sources.flags.server = Some(true);
        load(&sources).unwrap().config.dns
    })
});

/// With an `alt_domain` whose SOA leaves little room for a long name.
static ZONE: LazyLock<Zone> = LazyLock::new(|| {
    let alt = format!("{}.example", "a".repeat(63));
    Zone::new("consul", &alt, "unsu-ref").unwrap()
});

/// The same number each time, so that an input gives one answer.
#[derive(Debug)]
struct Same(u64);

impl Rng for Same {
    fn next_u64(&self) -> u64 {
        self.0
    }
}

/// A node with metadata of these sizes.
fn node(name: &str, address: &str, meta: &[usize]) -> Node {
    Node {
        node: name.into(),
        address: address.into(),
        meta: Some(
            (0..)
                .zip(meta)
                .map(|(i, len)| (format!("k{i}"), "v".repeat(*len)))
                .collect(),
        ),
        ..Node::default()
    }
}

/// Instances on nodes with names of `len` bytes, with `address` for one of their own if it is not
/// empty.
fn instances(count: usize, len: usize, address: &str, meta: &[usize]) -> Vec<CheckServiceNode> {
    let instance = |i| CheckServiceNode {
        node: Some(Box::new(node(
            &format!("{i:x<len$}"),
            &format!("10.9.0.{i}"),
            meta,
        ))),
        service: Some(Box::new(NodeService {
            address: address.into(),
            port: 80,
            ..NodeService::default()
        })),
        checks: None,
    };
    (0..count).map(instance).collect()
}

/// What `which` stands for, whatever was asked for.
fn found(which: u8, lookup: Lookup) -> Found {
    // The longest there is.
    let host = [
        "h".repeat(63),
        "o".repeat(63),
        "s".repeat(63),
        "t".repeat(61),
    ]
    .join(".");
    let is_query = matches!(lookup, Lookup::Query(_));
    let service = match lookup {
        Lookup::Service { name, .. } | Lookup::Query(name) => name,
        _ => String::new(),
    };
    let of = |nodes| Found::Instances {
        service,
        ttl: is_query.then_some(30),
        ordered: is_query,
        nodes,
    };
    let at = |address, meta| Found::Node(Box::new(node("web-1", address, meta)));
    match which {
        0 => at("10.9.0.1", &[20]),
        1 => at("db.example.com", &[20]),
        // One record of more than 512 bytes, of more than 4096, and of more than any message.
        2 => at("fd00::1", &[600]),
        3 => at("10.9.0.1", &[5000]),
        4 => at("10.9.0.1", &[70_000]),
        5 => of(vec![]),
        6 => of(instances(3, 5, "", &[])),
        7 => of(instances(3, 5, "", &[20])),
        8 => of(instances(1, 5, "", &[600])),
        9 => of(instances(20, 63, "", &[])),
        // More than TCP can carry.
        10 => at("10.9.0.1", &[40_000, 40_000]),
        11 => of(instances(20, 5, "cn.example.com", &[])),
        12 => of(instances(3, 5, "fd00::5", &[20])),
        // No node that DNS can name.
        13 => of(instances(3, 64, "", &[])),
        14 => of(instances(3, 5, &host, &[])),
        15 => Found::Address([10, 9, 0, 1].into()),
        16 => Found::Address([0xfd00, 0, 0, 0, 0, 0, 0, 5].into()),
        17 => Found::Name(dns_name(&host).unwrap()),
        18 => Found::Servers(None),
        19 => Found::Servers(Some(instances(5, 63, "", &[]))),
        20 => Found::Empty,
        21 => Found::Nothing,
        22 => Found::Outside,
        23 => Found::Transfer,
        _ => Found::Failed,
    }
}

/// Answers `data` without its first byte, which picks the transport, the config and what is found.
///
/// # Panics
/// If the reply is not one that may be sent.
pub fn query(data: &[u8]) {
    let Some((which, packet)) = data.split_first() else {
        return;
    };
    let (tcp, config, which) = (which % 2 == 1, which / 2 % 5, which / 10);
    let dns = CONFIGS.get(usize::from(config)).unwrap();
    let read = read(packet, tcp);
    // dns.md §14
    let is_reply = packet.get(2).is_some_and(|flags| flags & 0x80 != 0);
    let gets_none = is_reply || packet.len() < 12;
    assert_eq!(matches!(read, Read::Ignore), gets_none, "{read:?}");
    // The figures stand here again: a limit that the code loses must not be lost here too.
    // ruling: M6-Q30
    let largest = if tcp { 65_535 } else { 4096 };
    let (m, compress, room) = match read {
        Read::Ignore => return,
        // What every client takes (RFC 1035 §4.2.1), less 8 bytes (dns.md §13).
        Read::Refuse(m) => (m, true, 504),
        Read::Asked(asked) => {
            let with = Answering {
                dns,
                zone: &ZONE,
                serial: 7,
                rng: &Same(asked.id.into()),
            };
            let found = found(which, lookup(&asked.query.name, &ZONE));
            let m = answer(&asked, found, &with);
            // ruling: M6-Q30: only an answer that is alone, but for its address, may be larger than
            // the client's size.
            let is_alone = m.answers.len() == 1
                && m.authorities.is_empty()
                && m.additionals.len() <= 1
                && m.additionals
                    .iter()
                    .all(|r| r.record_type() != RecordType::TXT);
            let room = if is_alone {
                largest
            } else if tcp {
                largest - 8
            } else {
                usize::from(asked.edns.unwrap_or(512).clamp(512, 4096)) - 8
            };
            assert_eq!(m.queries, [asked.query]);
            // ruling: M6-Q32
            let checking_disabled = packet.get(3).is_some_and(|flags| flags & 0x10 != 0);
            assert_eq!(m.metadata.checking_disabled, checking_disabled, "CD");
            // ruling: M6-Q39
            let may_be_cut = dns.enable_truncate || m.answers.is_empty();
            assert!(may_be_cut || !m.metadata.truncation, "TC: {m:?}");
            (m, !dns.disable_compression, room)
        }
    };
    let bytes = encode(&m, compress).unwrap();
    assert!(
        bytes.len() <= room,
        "{} bytes for {room}: {m:?}",
        bytes.len()
    );
    assert_eq!(bytes.get(..2), packet.get(..2), "the ID");
    // RFC 1035 §4.1.1: QR, and RD as in the query.
    let flags = |of: &[u8]| of.get(2).map(|flags| flags & 0x81);
    assert_eq!(flags(&bytes), flags(packet).map(|f| f | 0x80), "QR, RD");
    assert_eq!(Message::from_vec(&bytes).unwrap(), m);
}

#[cfg(test)]
mod tests {
    // req: SEC-009, ARC-6
    #[test]
    fn the_seeds_of_the_fuzzer_do_not_panic() {
        let seeds = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fuzz/seeds/dns_query");
        let mut count = 0;
        for seed in std::fs::read_dir(seeds).unwrap() {
            let mut seed = std::fs::read(seed.unwrap().path()).unwrap();
            // Whole and cut short, and whole with all that can be found.
            for end in 0..=seed.len() {
                super::query(&seed[..end]);
            }
            for which in 0..=u8::MAX {
                seed[0] = which;
                super::query(&seed);
            }
            count += 1;
        }
        assert!(count >= 20);
    }
}
