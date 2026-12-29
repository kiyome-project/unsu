//! The recordings of `fixtures/dns/recorded/`, and messages compared as sets (dns.md §9). The unit
//! tests of `src/` include this file.

use std::path::Path;

use hickory_proto::op::Message;
use hickory_proto::rr::{RData, Record};

/// A recorded query and its answer.
pub struct Recorded {
    /// Name, type, `udp` or `tcp`, and flags.
    pub query: String,
    pub request: Vec<u8>,
    pub response: Message,
}

fn unhex(s: &str) -> Vec<u8> {
    let byte = |i| u8::from_str_radix(&s[i..i + 2], 16).unwrap();
    (0..s.len()).step_by(2).map(byte).collect()
}

/// The lines of `<name>.jsonl`.
pub fn load(name: &str) -> Vec<Recorded> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/dns/recorded")
        .join(name)
        .with_extension("jsonl");
    let text = std::fs::read_to_string(path).unwrap();
    let line = |line| {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        let text = |key| v[key].as_str().unwrap();
        Recorded {
            query: text("query").to_owned(),
            request: unhex(text("request_hex")),
            response: Message::from_vec(&unhex(text("response_hex"))).unwrap(),
        }
    };
    text.lines().map(line).collect()
}

/// A line of `fixtures/dns/m6/recorded/<name>.jsonl`, as `probe.py` there says.
pub struct Line {
    pub agent: String,
    pub case: String,
    /// Name, type, `udp` or `tcp`, and a note.
    pub query: String,
    pub request: Vec<u8>,
    /// Absent where none came, and where only its beginning was kept.
    pub response: Option<Message>,
    pub json: serde_json::Value,
}

impl Line {
    pub fn is_tcp(&self) -> bool {
        self.query.split(' ').any(|word| word == "tcp")
    }

    pub fn has_reply(&self) -> bool {
        self.json.get("error").is_none()
    }

    /// The number at this key, 0 without it.
    pub fn count(&self, key: &str) -> u64 {
        self.json["counts"][key].as_u64().unwrap_or_default()
    }
}

/// All lines of `fixtures/dns/m6/recorded/<name>.jsonl`.
pub fn all_m6(name: &str) -> Vec<serde_json::Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/dns/m6/recorded")
        .join(name)
        .with_extension("jsonl");
    let text = std::fs::read_to_string(path).unwrap();
    let lines = text.lines().map(serde_json::from_str);
    lines.collect::<Result<_, _>>().unwrap()
}

/// The lines of a query and its reply.
pub fn load_m6(name: &str) -> Vec<Line> {
    let line = |json: serde_json::Value| {
        let text = |key: &str| json[key].as_str().unwrap_or_default().to_owned();
        let request = unhex(json.get("request_hex")?.as_str()?);
        let response = json["response_hex"]
            .as_str()
            .filter(|hex| !hex.ends_with("..."));
        Some(Line {
            agent: text("agent"),
            case: text("case"),
            query: text("query"),
            request,
            response: response.and_then(|hex| Message::from_vec(&unhex(hex)).ok()),
            json,
        })
    };
    all_m6(name).into_iter().filter_map(line).collect()
}

/// What two equal answers have in common: header, question, OPT, and each section sorted, without
/// the SOA serial.
pub fn canon(m: &Message) -> Vec<String> {
    let mut lines = vec![format!("{:?} {:?} {:?}", m.metadata, m.queries, m.edns)];
    for (section, records) in [
        ("answer", &m.answers),
        ("authority", &m.authorities),
        ("additional", &m.additionals),
    ] {
        let line = |r: &Record| {
            let mut r = r.clone();
            if let RData::SOA(soa) = &mut r.data {
                soa.serial = 0;
            }
            format!("{section} {r:?}")
        };
        let mut section: Vec<_> = records.iter().map(line).collect();
        section.sort();
        lines.extend(section);
    }
    lines
}
