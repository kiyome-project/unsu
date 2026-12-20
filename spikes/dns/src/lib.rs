//! Spike for ADR-0010: Consul-compatible DNS answers as a pure function on `hickory-proto`.
//! `answer(query, catalog, config, tcp, rng) -> Message`; no I/O, no clock.
use hickory_proto::op::{Edns, Message, Query, ResponseCode};
use hickory_proto::rr::rdata::{A, AAAA, CNAME, NS, SOA, SRV, TXT};
use hickory_proto::rr::{Name, RData, Record, RecordType};
use std::net::{Ipv4Addr, Ipv6Addr};

pub mod catalog;
pub use catalog::{Addr, Catalog, Node, Svc};
pub mod harness;

/// Xorshift64: the shuffle source (the server shuffles every answer, dns.md section 8).
pub struct Rng(pub u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            v.swap(i, (self.next() % (i as u64 + 1)) as usize);
        }
    }
}

/// Server configuration (defaults of dns.md).
pub struct Config {
    pub dc: String,
    /// `server-N` NS targets and their glue addresses.
    pub servers: Vec<(String, Ipv4Addr)>,
    pub serial: u32,
    /// UDP answers without EDNS keep this many records (dns.md section 7).
    pub udp_limit: usize,
}

fn name(s: &str) -> Name {
    Name::from_ascii(s).expect("valid name")
}
fn rec(owner: &Name, d: RData) -> Record {
    Record::from_rdata(owner.clone(), 0, d)
}
fn hex_addr(a: &Addr) -> String {
    match a {
        Addr::V4(v) => hex::encode(v.octets()),
        Addr::V6(v) => hex::encode(v.octets()),
        Addr::Host(h) => h.clone(),
    }
}
/// A, AAAA or CNAME record for an address, `None` when `want` excludes it.
fn addr_rec(owner: &Name, a: &Addr, want: RecordType) -> Option<Record> {
    Some(rec(
        owner,
        match (a, want) {
            (Addr::V4(v), RecordType::A) => RData::A(A(*v)),
            (Addr::V6(v), RecordType::AAAA) => RData::AAAA(AAAA(*v)),
            (Addr::Host(h), _) => RData::CNAME(CNAME(name(&format!("{h}.")))),
            _ => return None,
        },
    ))
}
fn meta_recs(owner: &Name, n: &Node) -> Vec<Record> {
    n.meta
        .iter()
        .map(|(k, v)| {
            rec(
                owner,
                RData::TXT(
                    TXT::try_new([format!("{k}={v}").into_bytes()].into_iter()).expect("short txt"),
                ),
            )
        })
        .collect()
}

#[derive(Default)]
struct Out {
    rcode: Option<ResponseCode>,
    ans: Vec<Record>,
    auth: Vec<Record>,
    add: Vec<Record>,
}

struct Ctx<'a> {
    cat: &'a Catalog,
    cfg: &'a Config,
    qname: Name,
    qtype: RecordType,
    limit: Option<usize>,
}

impl Ctx<'_> {
    fn apex(&self) -> Name {
        name("consul.")
    }
    fn soa(&self) -> Record {
        rec(
            &self.apex(),
            RData::SOA(SOA::new(
                name("ns.consul."),
                name("hostmaster.consul."),
                self.cfg.serial,
                3600,
                600,
                86400,
                0,
            )),
        )
    }
    fn ns(&self, rng: &mut Rng) -> (Vec<Record>, Vec<Record>) {
        let mut ns: Vec<_> = self.cfg.servers.iter().collect();
        rng.shuffle(&mut ns);
        let target = |s: &str| name(&format!("{s}.node.{}.consul.", self.cfg.dc));
        let recs = ns
            .iter()
            .map(|(s, _)| rec(&self.apex(), RData::NS(NS(target(s)))))
            .collect();
        let glue = ns
            .iter()
            .map(|(s, ip)| rec(&target(s), RData::A(A(*ip))))
            .collect();
        (recs, glue)
    }
    fn nxdomain(&self) -> Out {
        Out {
            rcode: Some(ResponseCode::NXDomain),
            auth: vec![self.soa()],
            ..Out::default()
        }
    }
    fn nodata_soa(&self) -> Out {
        Out {
            auth: vec![self.soa()],
            ..Out::default()
        }
    }

    fn node(&self, n: &str, rng: &mut Rng) -> Out {
        let Some(node) = self.cat.node(n) else {
            return self.nxdomain();
        };
        let q = &self.qname;
        let meta = |rng: &mut Rng| {
            let mut m = meta_recs(q, node);
            rng.shuffle(&mut m);
            m
        };
        let mut o = Out::default();
        match self.qtype {
            RecordType::A | RecordType::AAAA => {
                o.ans.extend(addr_rec(q, &node.addr, self.qtype));
                o.add = meta(rng);
            }
            RecordType::ANY => {
                o.ans.extend(addr_rec(q, &node.addr, RecordType::A));
                if !matches!(node.addr, Addr::Host(_)) {
                    o.ans.extend(addr_rec(q, &node.addr, RecordType::AAAA));
                }
                if !matches!(node.addr, Addr::Host(_)) {
                    o.ans.extend(meta(rng));
                }
            }
            RecordType::TXT => o.ans = meta(rng),
            _ => {}
        }
        o
    }

    /// Instances of `svc` (optionally with `tag`, Connect-native only).
    fn instances(&self, svc: &str, tag: Option<&str>, native: bool, rng: &mut Rng) -> Out {
        let mut inst: Vec<&Svc> = self
            .cat
            .svcs
            .iter()
            .filter(|s| s.name == svc && (!native || s.native))
            .filter(|s| tag.is_none_or(|t| s.tags.iter().any(|x| x == t)))
            .collect();
        if inst.is_empty() {
            return self.nxdomain();
        }
        rng.shuffle(&mut inst);
        inst.truncate(self.limit.unwrap_or(usize::MAX));
        let q = &self.qname;
        let dc = &self.cfg.dc;
        let mut o = Out::default();
        match self.qtype {
            RecordType::SRV => {
                for s in inst {
                    let node = self.cat.node(&s.node).expect("catalog consistent");
                    let (target, tn, taddr, with_meta) = match &s.addr {
                        Some(a) if a != &node.addr && !matches!(node.addr, Addr::Host(_)) => {
                            let t = name(&format!("{}.addr.{dc}.consul.", hex_addr(a)));
                            (t.clone(), t, a.clone(), false)
                        }
                        _ => {
                            let t = match &node.addr {
                                Addr::Host(h) => name(&format!("{h}.")),
                                _ => name(&format!("{}.node.{dc}.consul.", node.name)),
                            };
                            (t.clone(), t, node.addr.clone(), true)
                        }
                    };
                    o.ans
                        .push(rec(q, RData::SRV(SRV::new(1, 1, s.port, target))));
                    if !matches!(taddr, Addr::Host(_)) {
                        let want = if matches!(taddr, Addr::V4(_)) {
                            RecordType::A
                        } else {
                            RecordType::AAAA
                        };
                        o.add.extend(addr_rec(&tn, &taddr, want));
                        if with_meta {
                            o.add.extend(meta_recs(&tn, node));
                        }
                    }
                }
            }
            t => {
                // A, TXT and ANY answer the A records; AAAA the AAAA records (dns.md section 5)
                let want = if t == RecordType::AAAA {
                    RecordType::AAAA
                } else {
                    RecordType::A
                };
                for s in inst {
                    let node = self.cat.node(&s.node).expect("catalog consistent");
                    o.ans
                        .extend(addr_rec(q, s.addr.as_ref().unwrap_or(&node.addr), want));
                }
                if o.ans.is_empty() {
                    return self.nodata_soa();
                }
            }
        }
        o
    }

    fn service(&self, rest: &[String], native: bool, rng: &mut Rng) -> Out {
        match rest {
            [s] => self.instances(s, None, native, rng),
            [a, b] if a.starts_with('_') => {
                let tag = (b != "_tcp").then(|| b.trim_start_matches('_'));
                self.instances(a.trim_start_matches('_'), tag, native, rng)
            }
            [t, s] => self.instances(s, Some(t), native, rng),
            _ => self.nxdomain(),
        }
    }

    fn addr(&self, h: &str) -> Out {
        let b = hex::decode(h).unwrap_or_default();
        let a = match b.len() {
            4 => Addr::V4(Ipv4Addr::new(b[0], b[1], b[2], b[3])),
            16 => Addr::V6(Ipv6Addr::from(
                <[u8; 16]>::try_from(&b[..]).expect("len 16"),
            )),
            _ => return self.nxdomain(),
        };
        let (own, other) = if matches!(a, Addr::V4(_)) {
            (RecordType::A, RecordType::AAAA)
        } else {
            (RecordType::AAAA, RecordType::A)
        };
        let r = addr_rec(&self.qname, &a, own);
        let mut o = Out::default();
        if self.qtype == own || self.qtype == RecordType::ANY {
            o.ans.extend(r);
        } else {
            o.add.extend(r);
        }
        let _ = other;
        o
    }
}

/// Builds the response to the single-question `query`.
pub fn answer(query: &Message, cat: &Catalog, cfg: &Config, tcp: bool, rng: &mut Rng) -> Message {
    let mut m = Message::response(query.metadata.id, query.metadata.op_code);
    m.metadata.recursion_desired = query.metadata.recursion_desired;
    m.queries = query.queries.clone();
    let Some(Query {
        name: qn,
        query_type: qt,
        ..
    }) = query.queries.first().cloned()
    else {
        m.metadata.response_code = ResponseCode::FormErr;
        return m;
    };
    let edns = query.edns.is_some();
    let labels: Vec<String> = qn
        .iter()
        .map(|l| String::from_utf8_lossy(l).to_ascii_lowercase())
        .collect();
    let Some((last, rest)) = labels.split_last() else {
        m.metadata.response_code = ResponseCode::Refused;
        return m;
    };
    if last != "consul" {
        m.metadata.response_code = ResponseCode::Refused; // recursion off, AA=0
        return m;
    }
    m.metadata.authoritative = true;
    let ctx = Ctx {
        cat,
        cfg,
        qname: qn,
        qtype: qt,
        limit: (!tcp && !edns).then_some(cfg.udp_limit),
    };
    let mut o = match qt {
        RecordType::SOA | RecordType::NS => {
            let (ns, glue) = ctx.ns(rng);
            if qt == RecordType::SOA {
                Out {
                    ans: vec![ctx.soa()],
                    auth: ns,
                    add: glue,
                    ..Out::default()
                }
            } else {
                Out {
                    ans: ns,
                    add: glue,
                    ..Out::default()
                }
            }
        }
        _ => {
            // strip an optional datacenter label; any other one is NXDOMAIN
            const KINDS: [&str; 6] = ["node", "service", "query", "addr", "connect", "virtual"];
            let (body, kind) = match rest {
                [b @ .., k, dc] if KINDS.contains(&k.as_str()) => {
                    if *dc == cfg.dc {
                        (Some(b), k)
                    } else {
                        (None, k)
                    }
                }
                [b @ .., k] if KINDS.contains(&k.as_str()) => (Some(b), k),
                _ => (None, &String::new()),
            };
            match (body, kind.as_str()) {
                (None, _) | (Some([]), _) => ctx.nxdomain(),
                (Some([n]), "node") => ctx.node(n, rng),
                (Some(b), "service") => ctx.service(b, false, rng),
                (Some(b), "connect") => ctx.service(b, true, rng),
                // prepared query `web-pq` is a fixed catalog entry (web, tag v1)
                (Some([q]), "query") if q == "web-pq" => {
                    ctx.instances("web", Some("v1"), false, rng)
                }
                (Some([h]), "addr") => ctx.addr(h),
                (Some(_), "virtual") => Out::default(),
                _ => ctx.nxdomain(),
            }
        }
    };
    m.metadata.response_code = o.rcode.unwrap_or(ResponseCode::NoError);
    m.answers = std::mem::take(&mut o.ans);
    m.authorities = std::mem::take(&mut o.auth);
    m.additionals = std::mem::take(&mut o.add);
    if edns {
        let mut e = Edns::new();
        e.set_max_payload(4096);
        m.edns = Some(e);
    }
    m
}
