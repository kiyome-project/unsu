//! The sizes and counts of `fixtures/dns/m6/recorded/` (dns.md §13), with the instances and nodes that
//! `probe.py` there registers. Which of them a cut leaves is random, so the counts are compared, and
//! the sizes, as all names of a service have one length.

use kiyome_testkit::SeededRng;
use unsu_config::Dns;
use unsu_structs::{CheckServiceNode, Node, NodeService};

use crate::answer::tests::dns;
use crate::answer::{Answering, Found, answer};
use crate::lookup::Zone;
use crate::packet::{Asked, Read, encode, read};
use crate::recording::{Line, canon, load_m6};

/// `count` nodes; `name` and `meta` say what each is.
struct Data {
    count: usize,
    name: Box<dyn Fn(usize) -> String>,
    meta: Vec<(String, String)>,
    v6: bool,
    /// How many addresses they have together.
    addresses: usize,
}

fn data(
    count: usize,
    name: impl Fn(usize) -> String + 'static,
    pairs: usize,
    value: usize,
) -> Data {
    Data {
        count,
        name: Box::new(name),
        meta: (0..pairs)
            .map(|i| (format!("k{i:02}"), "v".repeat(value)))
            .collect(),
        v6: false,
        addresses: usize::MAX,
    }
}

/// `name`, filled with `x` up to `len` bytes.
fn filled(name: &str, len: usize) -> String {
    format!("{name:x<len$}")
}

fn number(s: &str) -> usize {
    s.parse().unwrap_or_else(|_| panic!("{s} is no number"))
}

/// The instances of a service of `f19`.
fn in_f19(label: &str) -> usize {
    match label {
        "three" => 3,
        "four" => 4,
        _ => 10,
    }
}

/// What `label` stands for in this case.
fn registered(case: &str, label: &str) -> Data {
    let n = |range| number(&label[range]);
    match case {
        "names" => match n(1..3) {
            1 => data(20, |i| "abcdefghijklmnopqrst"[i..=i].into(), 0, 0),
            len => data(
                20,
                move |i| format!("n{len}{}{i:02}", "x".repeat(len - 5)),
                0,
                0,
            ),
        },
        "edge-srv" => {
            let start = label.find(|c: char| c.is_ascii_digit()).unwrap();
            let total = number(&label[start..]);
            let len = move |i| total / 4 + usize::from(i < total % 4);
            data(4, move |i| "b".repeat(len(i) - 1) + &i.to_string(), 0, 0)
        }
        "edge-a" => data(20, |i| format!("a{i}"), 0, 0),
        "meta" | "meta-node" => {
            let service = label.trim_end_matches("-00").to_owned();
            let (pairs, value) = match &*service {
                "m1" => (1, 20),
                "m2" => (2, 20),
                "m3x200" => (3, 200),
                other => (1, number(&other[1..])),
            };
            let mut data = data(20, move |i| format!("{service}-{i:02}"), pairs, value);
            for (i, (key, _)) in data.meta.iter_mut().enumerate() {
                *key = "klm"[i..=i].into();
            }
            data
        }
        "a-by-n" => data(n(1..3), |i| format!("c{i:02}"), 0, 0),
        "srv-by-n" => {
            let (n, len) = (n(1..3), n(3..5));
            data(n, move |i| format!("{i:x<len$}"), 0, 0)
        }
        "srv-by-name" => {
            let len = n(1..3);
            data(12, move |i| filled(&format!("w{len:02}{i:02}"), len), 0, 0)
        }
        "txt-by-n" => {
            let (size, n) = label[1..].split_once('-').unwrap();
            data(1, |_| String::new(), number(n), number(size))
        }
        "exact-txt" => data(1, |_| String::new(), n(1..2), n(4..6)),
        "exact-a" | "exact-srv" => data(9, |i| format!("y{i}"), 0, 0),
        "srv-meta" | "node-meta" => {
            let (pairs, rest) = label[1..].split_once('x').unwrap();
            let (value, n) = rest.split_once('-').unwrap();
            let n = number(n.split('-').next().unwrap());
            let label = label.to_owned();
            let mut data = data(
                n,
                move |i| format!("{label}-{i}"),
                number(pairs),
                number(value),
            );
            for (i, (key, _)) in data.meta.iter_mut().enumerate() {
                *key = format!("k{i}");
            }
            data
        }
        "srv-meta-size" | "sizes-meta" => {
            let (n, name, value) = match label
                .strip_prefix("u3xs")
                .or_else(|| label.strip_suffix("u3x"))
            {
                Some(rest) => (3, format!("uu{:02}", rest.len()), 116),
                None if case == "sizes-meta" => (5, label.to_owned(), n(1..label.len())),
                None => (n(1..2), label.to_owned(), n(3..label.len())),
            };
            let mut data = data(n, move |i| format!("{name}-{i}"), 1, value);
            data.meta[0].0 = "k".into();
            data
        }
        "sizes" | "sizes-step" => {
            let label = label.to_owned();
            let n = if label == "big" { 20 } else { 200 };
            data(n, move |i| format!("{label}-{i:03}"), 0, 0)
        }
        "large" => {
            let n = if label == "vast" { 2000 } else { n(1..4) };
            data(n, |i| filled(&format!("n{i:04}"), 63), 0, 0)
        }
        "limits" => Data {
            v6: label == "six",
            ..data(20, |i| format!("big-{i:02}"), 0, 0)
        },
        "truncate" => Data {
            v6: label == "tenv6",
            addresses: if label == "two-addresses" { 2 } else { 10 },
            ..data(in_f19(label), |i| format!("t-{i:02}"), 0, 0)
        },
        _ => panic!("{case}"),
    }
}

fn found(line: &Line) -> Found {
    let mut labels = line.query.split('.');
    let (label, kind) = (labels.next().unwrap(), labels.next().unwrap());
    let data = registered(&line.case, label);
    let node = |i| {
        let n = i % data.addresses;
        Node {
            node: (data.name)(i),
            address: if data.v6 {
                format!("fd00::2:{n:x}")
            } else {
                format!("10.9.{}.{}", n / 250, n % 250 + 1)
            },
            meta: Some(data.meta.iter().cloned().collect()),
            ..Node::default()
        }
    };
    if kind == "node" {
        return Found::Node(Box::new(node(0)));
    }
    let instance = |i| CheckServiceNode {
        node: Some(Box::new(node(i))),
        service: Some(Box::new(NodeService {
            port: 80,
            ..NodeService::default()
        })),
        checks: None,
    };
    Found::Instances {
        service: label.into(),
        ttl: None,
        ordered: false,
        nodes: (0..data.count).map(instance).collect(),
    }
}

/// The `dns_config` of an agent of `run.sh`.
fn agent(name: &str) -> Dns {
    let udp_answer_limit = match name {
        "l10" => 10,
        "l20" | "l20t" | "nocomp20" | "a12" | "on20" => 20,
        "l50" => 50,
        "u0" => 0,
        _ => 3,
    };
    Dns {
        udp_answer_limit,
        enable_truncate: matches!(name, "l20t" | "trunc" | "on" | "on20" | "on5" | "nolimit"),
        disable_compression: name.starts_with("nocomp"),
        a_record_limit: match name {
            "a2" => 2,
            "on" | "on20" | "off" => 3,
            "on5" => 5,
            "a12" => 12,
            _ => 0,
        },
        ..dns()
    }
}

fn asked(line: &Line) -> Asked {
    match read(&line.request, line.is_tcp()) {
        Read::Asked(asked) => asked,
        other => panic!("{}: {other:?}", line.query),
    }
}

/// Replays the lines of `case`; the number of those that differ on purpose.
fn replay(file: &str, case: &str) -> (usize, usize) {
    let zone = Zone::new("consul", "", "m6").unwrap();
    let rng = SeededRng::new(1);
    let (mut same, mut kept) = (0, 0);
    for line in load_m6(file).iter().filter(|l| l.case == case) {
        let what = format!("{case} {} {}", line.agent, line.query);
        let is_consul = line.query.starts_with("consul.");
        // §13.1: metadata over 255 bytes gets no reply there (ruling: M6-Q36: here it does).
        if is_consul || !line.has_reply() {
            continue;
        }
        let dns = agent(&line.agent);
        let asked = asked(line);
        let with = Answering {
            dns: &dns,
            zone: &zone,
            serial: 7,
            rng: &rng,
        };
        let m = answer(&asked, found(line), &with);
        let of = |kind: &str| {
            let is = |r: &&hickory_proto::rr::Record| r.record_type().to_string() == kind;
            u64::try_from(m.additionals.iter().filter(is).count()).unwrap()
        };
        let got = (
            u64::try_from(m.answers.len()).unwrap(),
            of("A") + of("AAAA"),
            of("TXT"),
            u64::from(m.metadata.truncation),
        );
        let recorded = (
            line.count("answer"),
            line.count("additional A") + line.count("additional AAAA"),
            line.count("additional TXT"),
            line.count("tc"),
        );
        // No message is larger than 65535 bytes, so its size in full can be missing.
        let size = |compress| encode(&m, compress).map(|b| b.len() as u64);
        let sizes = [size(!dns.disable_compression), size(false)];
        if line.agent == "u0" && recorded.0 == 0 {
            // ruling: M6-Q31: an answer, as with a limit of 8 or more.
            assert!(got.0 > 0, "{what}");
            kept += 1;
        } else if got != recorded && !line.is_tcp() && asked.edns > Some(4096) {
            // ruling: M6-Q30: no answer over UDP is larger than for a size of 4096.
            assert!(got.0 < recorded.0 && sizes[0] <= Some(4088), "{what}");
            kept += 1;
        } else if got != recorded {
            // ruling: M6-Q30: the answer that Consul drops though it fits, and the metadata beside
            // an answer that is alone.
            let (answers, addresses, texts, _) = recorded;
            let one_more = (answers + 1, addresses + 1, 0, u64::from(false));
            let is_alone = answers <= 1 && texts > 0;
            let room = usize::try_from(line.json["wire"].as_u64().unwrap()).unwrap();
            assert!(
                got == one_more || (is_alone && got == (answers, addresses, 0, 0) && room > 504),
                "{what}: {got:?} for {recorded:?}"
            );
            kept += 1;
        } else {
            let recorded = ["wire", "uncompressed"].map(|k| line.json[k].as_u64());
            let recorded = recorded.map(|n| n.filter(|n| *n <= 65535));
            assert_eq!(sizes, recorded, "{what}");
            same += 1;
        }
    }
    (same, kept)
}

// req: DNS-002, DNS-004
#[test]
fn cuts_as_recorded() {
    let table = [
        ("f1", "names", (80, 0)),
        ("f1", "edge-srv", (72, 0)),
        ("f1", "edge-a", (64, 0)),
        ("f1", "meta", (48, 0)),
        ("f1", "meta-node", (48, 4)),
        ("f1b", "a-by-n", (280, 0)),
        ("f1b", "srv-by-n", (168, 0)),
        ("f1b", "srv-by-name", (116, 0)),
        ("f1b", "txt-by-n", (320, 0)),
        ("f1c", "exact-txt", (192, 0)),
        ("f1c", "exact-a", (44, 0)),
        ("f1c", "exact-srv", (44, 0)),
        ("f1c", "srv-meta", (163, 5)),
        ("f1c", "node-meta", (46, 2)),
        ("f1d", "srv-meta-size", (604, 91)),
        ("f2", "sizes", (150, 6)),
        ("f2", "sizes-step", (20, 0)),
        ("f2", "sizes-meta", (99, 21)),
        ("f3", "large", (60, 30)),
        ("f10", "limits", (136, 8)),
        ("f19", "truncate", (500, 0)),
    ];
    // How many lines give the same, and how many differ on purpose.
    for (file, case, count) in table {
        assert_eq!(replay(file, case), count, "{file} {case}");
    }
}

// req: DNS-003
#[test]
fn sizes_are_those_of_consul() {
    let mut read = 0;
    let files = [
        "f1", "f1b", "f1c", "f1d", "f2", "f3", "f6", "f8", "f12", "f14", "f15",
    ];
    for line in files.iter().flat_map(|f| load_m6(f)) {
        let Some(m) = &line.response else { continue };
        let sizes = [true, false].map(|c| encode(m, c).unwrap());
        let recorded = ["wire", "uncompressed"].map(|k| line.json[k].as_u64().unwrap());
        assert_eq!(
            sizes.each_ref().map(|b| b.len() as u64),
            recorded,
            "{}",
            line.query
        );
        let again = hickory_proto::op::Message::from_vec(&sizes[0]).unwrap();
        assert_eq!(canon(&again), canon(m), "{}", line.query);
        read += 1;
    }
    assert_eq!(read, 3562);
}
