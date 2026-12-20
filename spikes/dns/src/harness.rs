//! Compares built answers with `fixtures/dns/recorded/queries.jsonl`.
use crate::{Catalog, Config, Rng, answer};
use hickory_proto::op::Message;
use hickory_proto::rr::Record;
use std::net::Ipv4Addr;

pub struct Rec {
    pub query: String,
    pub req: Vec<u8>,
    pub resp: Vec<u8>,
}

pub fn load() -> Vec<Rec> {
    let p = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/dns/recorded/queries.jsonl"
    );
    std::fs::read_to_string(p)
        .expect("recordings")
        .lines()
        .map(|l| {
            let v: serde_json::Value = serde_json::from_str(l).expect("json");
            let s = |k: &str| v[k].as_str().expect("string").to_string();
            Rec {
                query: s("query"),
                req: hex::decode(s("request_hex")).expect("hex"),
                resp: hex::decode(s("response_hex")).expect("hex"),
            }
        })
        .collect()
}

/// Form of a recorded query, for the per-form tally.
pub fn form(q: &str) -> &'static str {
    let n = q
        .split(' ')
        .next()
        .unwrap_or("")
        .trim_end_matches('.')
        .to_ascii_lowercase();
    let t = q.split(' ').nth(1).unwrap_or("");
    let has = |k: &str| n.contains(&format!(".{k}.")) || n.ends_with(&format!(".{k}"));
    if !n.ends_with("consul") {
        if n.ends_with("arpa") {
            "ptr (not built)"
        } else {
            "outside domain"
        }
    } else if t == "SOA" || t == "NS" {
        "soa/ns"
    } else if has("addr") {
        "addr"
    } else if has("node") {
        "node"
    } else if has("query") {
        "prepared query"
    } else if has("connect") {
        "connect"
    } else if has("service") {
        if n.starts_with('_') {
            "service (rfc2782)"
        } else {
            "service"
        }
    } else {
        "apex / other"
    }
}

fn masked(r: &Record, serial: bool) -> String {
    let mut s = format!(
        "{} {} {}",
        r.name.to_ascii().to_ascii_lowercase(),
        r.record_type(),
        r.data
    );
    if serial && r.record_type() == hickory_proto::rr::RecordType::SOA {
        s = s.split(' ').take(4).collect::<Vec<_>>().join(" ") + " <soa>";
    }
    if s.contains(" 10.89.") {
        s = s.split(' ').take(2).collect::<Vec<_>>().join(" ") + " <compose-ip>";
    }
    s
}

/// The normalised comparison form: header, question, sorted sections (dns.md section 9).
pub fn canon(m: &Message, counts_only: bool) -> Vec<String> {
    let md = &m.metadata;
    let mut v = vec![format!(
        "id={:#x} qr={:?} op={:?} aa={} tc={} rd={} ra={} ad={} cd={} rcode={:?} edns={:?}",
        md.id,
        md.message_type,
        md.op_code,
        md.authoritative,
        md.truncation,
        md.recursion_desired,
        md.recursion_available,
        md.authentic_data,
        md.checking_disabled,
        md.response_code,
        m.edns.as_ref().map(|e| (
            e.max_payload(),
            e.rcode_high(),
            e.version(),
            e.options().as_ref().len()
        )),
    )];
    v.extend(
        m.queries
            .iter()
            .map(|q| format!("Q {} {} {:?}", q.name, q.query_type, q.query_class)),
    );
    for (tag, sec) in [
        ("AN", &m.answers),
        ("NS", &m.authorities),
        ("AR", &m.additionals),
    ] {
        if counts_only && tag != "NS" {
            v.push(format!("{tag} count={}", sec.len()));
            continue;
        }
        let mut s: Vec<_> = sec
            .iter()
            .map(|r| format!("{tag} {}", masked(r, true)))
            .collect();
        s.sort();
        v.extend(s);
    }
    v
}

/// Result of the byte comparison.
pub enum Bytes {
    Equal,
    Differ(String),
    /// `subset` queries (random subset, counts only) and queries that already differ normalised.
    NotCompared,
}

pub struct Outcome {
    pub query: String,
    pub form: &'static str,
    /// `None` when equal after normalisation; otherwise the differing lines.
    pub semantic: Option<String>,
    /// byte comparison after ordering my sections like the recording; `None` = identical.
    pub bytes: Bytes,
}

pub fn config(serial: u32) -> Config {
    Config {
        dc: "unsu-ref".into(),
        servers: (1..=3u8)
            .map(|i| (format!("server-{i}"), Ipv4Addr::new(10, 89, 11, i + 1)))
            .collect(),
        serial,
        udp_limit: 3,
    }
}

fn reorder(mine: &mut [Record], recorded: &[Record]) {
    let key = |r: &Record| {
        format!(
            "{} {} {}",
            r.name.to_ascii().to_ascii_lowercase(),
            r.record_type(),
            r.data
        )
    };
    let rk: Vec<String> = recorded.iter().map(key).collect();
    mine.sort_by_key(|r| rk.iter().position(|x| *x == key(r)).unwrap_or(usize::MAX));
}

pub fn run_one(r: &Rec, rng: &mut Rng) -> Outcome {
    let rec_msg = Message::from_vec(&r.resp).expect("recorded response decodes");
    let req = Message::from_vec(&r.req).expect("request decodes");
    let client_ip = Ipv4Addr::new(10, 89, 11, 5); // client-1, from `client-1.node.consul A`
    let serial = rec_msg
        .answers
        .iter()
        .chain(&rec_msg.authorities)
        .find_map(|x| match &x.data {
            hickory_proto::rr::RData::SOA(s) => Some(s.serial),
            _ => None,
        })
        .unwrap_or(0);
    let cat = Catalog::recorded(client_ip);
    let cfg = config(serial);
    let tcp = r.query.contains(" tcp");
    let subset = r.query.ends_with(" subset");
    let mut mine = answer(&req, &cat, &cfg, tcp, rng);
    let (a, b) = (canon(&mine, subset), canon(&rec_msg, subset));
    let semantic = (a != b).then(|| {
        let mut d = String::new();
        for l in a.iter().filter(|l| !b.contains(l)) {
            d += &format!("  mine only: {l}\n");
        }
        for l in b.iter().filter(|l| !a.contains(l)) {
            d += &format!("  recorded only: {l}\n");
        }
        d
    });
    let bytes = if subset || semantic.is_some() {
        Bytes::NotCompared
    } else {
        reorder(&mut mine.answers, &rec_msg.answers);
        reorder(&mut mine.authorities, &rec_msg.authorities);
        reorder(&mut mine.additionals, &rec_msg.additionals);
        let out = mine.to_vec().expect("encodes");
        if out == r.resp {
            Bytes::Equal
        } else {
            let at = out
                .iter()
                .zip(&r.resp)
                .position(|(x, y)| x != y)
                .unwrap_or(out.len().min(r.resp.len()));
            let w = |v: &[u8]| hex::encode(&v[at.saturating_sub(4)..(at + 12).min(v.len())]);
            Bytes::Differ(format!(
                "len mine {} recorded {}, first diff at byte {at}: mine ..{} recorded ..{}",
                out.len(),
                r.resp.len(),
                w(&out),
                w(&r.resp)
            ))
        }
    };
    Outcome {
        query: r.query.clone(),
        form: form(&r.query),
        semantic,
        bytes,
    }
}
