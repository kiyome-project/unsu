//! What the targets of `fuzz/fuzz_targets/` run: `dns_query.rs` all that a packet passes but the lookup
//! in the state, and `dns_reply.rs` all that one from a recursor passes.
#![allow(clippy::unwrap_used, clippy::panic)] // no part of the product

use std::sync::LazyLock;

use hickory_proto::op::Message;
use hickory_proto::rr::{Name, RData, RecordType};
use hickory_proto::serialize::binary::BinDecoder;
use kiyome_core::Rng;
use unsu_config::{Dns, Source, Sources, load};
use unsu_structs::{CheckServiceNode, Node, NodeService};

use crate::answer::{Answering, Found, answer};
use crate::lookup::{Lookup, Zone, dns_name, lookup};
use crate::packet::{Read, encode, question, read};
use crate::recurse::{Question, Verdict, accept, chain, relay};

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

/// What a recursor sent, without the first three bytes: how the client asked, and its size. The
/// client asks what stands in the packet, as another question would only be ignored.
///
/// # Panics
/// If an answer passes that is none, or if the client gets one that it cannot take.
pub fn reply(data: &[u8]) {
    const HEADER: usize = 12;
    let Some((&[how, high, low], packet)) = data.split_first_chunk() else {
        return;
    };
    // A name and four bytes at most, so that nothing is too long for a query over UDP.
    let rest = packet.iter().skip(HEADER).take(259);
    // Its ID, which is not the one of the packet to the recursor, and one question.
    let mut client = [0xab, 0xcd, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0].to_vec();
    client.extend(rest);
    if how & 4 != 0 {
        client
            .iter_mut()
            .skip(HEADER)
            .for_each(u8::make_ascii_uppercase);
    }
    let Read::Asked(mut asked) = read(&client, false) else {
        return;
    };
    asked.tcp = how & 1 != 0;
    asked.edns = (how & 2 != 0).then_some(u16::from_be_bytes([high, low]));
    let Some(sent) = Question::of(&asked) else {
        return;
    };
    if accept(&sent, 0x1234, packet) != Verdict::Answer {
        return;
    }
    // RFC 1035 §4.1.1: the ID, QR, opcode 0, one question; dns.md §19: NOERROR or NXDOMAIN.
    let mut head = *packet.first_chunk::<6>().unwrap();
    head[2] &= 0xf8;
    head[3] &= 0xf;
    assert!(matches!(head, [0x12, 0x34, 0x80, 0 | 3, 0, 1]), "{head:?}");

    let got = relay(&asked, packet);
    // The figures stand here again, as above.
    let room = match asked.edns {
        _ if asked.tcp => 65_535,
        Some(size) => usize::from(size.clamp(512, 4096)),
        None => 512,
    };
    assert_eq!(got.get(..2), client.get(..2), "the ID");
    let mut decoder = BinDecoder::new(&got);
    decoder.read_slice(HEADER).unwrap();
    let theirs = question(&mut decoder).unwrap();
    assert_eq!(theirs, asked.query);
    assert!(theirs.name.eq_case(&asked.query.name), "{theirs}");
    if packet.len() <= room {
        let end = decoder.index();
        assert_eq!(got.get(2..HEADER), packet.get(2..HEADER));
        assert_eq!(got.get(end..), packet.get(end..));
    } else {
        assert!(got.len() <= 512 && decoder.is_empty());
        assert_eq!(got.get(2).unwrap() & 2, 2, "TC");
    }
    follows(&got, &asked.query.name);
}

/// What `reply` says of a host name hangs together.
fn follows(reply: &[u8], host: &Name) {
    let (records, is_cut) = chain(reply, host);
    assert!(records.is_empty() || !is_cut);
    let (mut name, mut links, mut has_address) = (host.clone(), 0, false);
    for record in records {
        assert_eq!(record.name, name);
        match record.data {
            RData::CNAME(to) => {
                assert!(!has_address);
                name = to.0;
                links += 1;
            }
            RData::A(_) => has_address = true,
            data => panic!("{data}"),
        }
    }
    // ruling: REC-Q10
    assert!(links <= 8);
}

#[cfg(test)]
mod tests {
    // req: SEC-009, ARC-6, DNSS-004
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

    // req: SEC-009, ARC-6, DNSS-004
    #[test]
    fn the_seeds_of_replies_do_not_panic() {
        let seeds = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fuzz/seeds/dns_reply");
        let mut count = 0;
        for seed in std::fs::read_dir(seeds).unwrap() {
            let mut seed = std::fs::read(seed.unwrap().path()).unwrap();
            for end in 0..=seed.len() {
                super::reply(&seed[..end]);
            }
            // Too large for some of these clients.
            seed.resize(3 + 5000, 0);
            for how in 0..8 {
                seed[0] = how;
                for len in [512, 513, 1232, 1233, 4096, 4097, 5000] {
                    super::reply(&seed[..3 + len]);
                }
            }
            count += 1;
        }
        assert!(count >= 10);
    }
}
